/**
 * @file dump_text_conversion_test.cpp
 * @brief Loading a dump whose text was normalized by an earlier release, in both dump containers.
 */

#include <gtest/gtest.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "storage/document_store.h"
#include "storage/dump_format.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "support/log_capture.h"
#include "utils/binary_io.h"
#include "utils/error.h"
#include "utils/string_utils.h"

namespace mygramdb::storage {
namespace {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygramdb::utils::kTextNormalizationForm;

using ContextMap = std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>;

constexpr const char* kConvertedEvent = "dump_text_normalization_converted";
constexpr const char* kLivePrimaryKey = "live";

/// What a release before the current form stored: the text it normalized to
/// under width "narrow", which split a voiced kana in two halfwidth characters.
struct Row {
  std::string primary_key;
  std::string original;
  std::string older_text;
};

const std::vector<Row>& KanaRows() {
  static const std::vector<Row> rows{{"voiced", "ガラス", "ｶﾞﾗｽ"},
                                     {"unvoiced", "カメラ", "ｶﾒﾗ"},
                                     {"short", "ガ", "ｶﾞ"},
                                     {"ascii", "Glass", "Glass"},
                                     {"null", "", ""}};
  return rows;
}

struct Table {
  explicit Table(bool nfkc = true, const std::string& width = "narrow")
      : index(2, 1, index::kDefaultRoaringThreshold, true, nfkc, width, false) {}

  void Add(const std::string& primary_key, const std::string& indexed, const std::string& normalized,
           const std::string& original) {
    const auto doc_id = store.AddDocument(primary_key, {}, normalized, original);
    ASSERT_TRUE(doc_id);
    if (!indexed.empty()) {
      index.AddDocument(*doc_id, indexed);
    }
  }

  std::optional<std::string> TextOf(const std::string& primary_key) const {
    const auto doc_id = store.GetDocId(primary_key);
    return doc_id ? store.GetNormalizedText(*doc_id) : std::nullopt;
  }

  index::Index index;
  DocumentStore store;
};

/// Parameter: whether the container is V1.
class DumpTextConversionTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    path_ = (std::filesystem::temp_directory_path() /
             ("text_conversion_" + std::to_string(getpid()) + (GetParam() ? "_v1.dmp" : "_v2.dmp")))
                .string();
    config::TableConfig table;
    table.name = "articles";
    config_.tables.push_back(table);
  }
  void TearDown() override { std::filesystem::remove(path_); }

  void Write(Table& source) {
    const ContextMap contexts{{"articles", {&source.index, &source.store}}};
    ASSERT_TRUE(GetParam() ? dump_v1::WriteDumpV1(path_, "dumped-gtid", config_, contexts)
                           : dump_v2::WriteDump(path_, "dumped-gtid", config_, contexts));
  }

  std::string FileBytes() const {
    std::ifstream input(path_, std::ios::binary);
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
  }

  /// Make the written dump record that its text has form @p form.
  void RecordForm(uint32_t form) {
    std::ostringstream metadata_stream;
    ASSERT_TRUE(dump_v1::SerializeCompatibilityMetadata(metadata_stream, config_));
    std::string metadata = metadata_stream.str();
    std::string bytes = FileBytes();
    const size_t at = bytes.find(metadata);
    ASSERT_NE(at, std::string::npos);
    std::ostringstream encoded_form;
    ASSERT_TRUE(mygramdb::utils::WriteBinary(encoded_form, form));
    metadata.replace(metadata.size() - sizeof(form), sizeof(form), encoded_form.str());
    bytes.replace(at, metadata.size(), metadata);
    if (!GetParam()) {
      PutCrc(bytes, at - dump_format::kSectionEnvelopeSize + sizeof(uint32_t), metadata);
    }
    const size_t file_crc_at = static_cast<size_t>(dump_v1::kHeaderFileCRC32Offset);
    bytes.replace(file_crc_at, sizeof(uint32_t), sizeof(uint32_t), '\0');
    PutCrc(bytes, file_crc_at, std::string(bytes));
    std::ofstream(path_, std::ios::binary | std::ios::trunc) << bytes;
  }

  static void PutCrc(std::string& bytes, size_t offset, const std::string& covered) {
    const auto crc = static_cast<uint32_t>(
        crc32(0, reinterpret_cast<const Bytef*>(covered.data()), static_cast<uInt>(covered.size())));
    std::ostringstream encoded;
    ASSERT_TRUE(mygramdb::utils::WriteBinary(encoded, crc));
    bytes.replace(offset, sizeof(crc), encoded.str());
  }

  Expected<void, Error> Read(Table& live, const dump_format::RestoreLimits& limits = {},
                             const dump_v2::DumpCancellationCallback& cancelled = {}) {
    ContextMap contexts{{"articles", {&live.index, &live.store}}};
    config::Config loaded_config;
    std::string gtid;
    validated_ = false;
    installed_ = false;
    return dump_v2::ReadDump(
        path_, gtid, loaded_config, contexts, nullptr, nullptr, nullptr,
        [this](const config::Config&) -> Expected<void, Error> {
          validated_ = true;
          return {};
        },
        limits, nullptr, cancelled, [this] { installed_ = true; });
  }

  static void FillLive(Table& live) { live.Add(kLivePrimaryKey, "live text", "live text", "live text"); }

  void ExpectLiveUntouched(const Table& live) const {
    EXPECT_FALSE(installed_);
    EXPECT_EQ(live.store.Size(), 1U);
    EXPECT_TRUE(live.store.GetDocId(kLivePrimaryKey).has_value());
    EXPECT_EQ(live.index.Count("li"), 1U);
  }

  /// The converted table must equal one built from the source text directly.
  static void ExpectSameAsBuiltFromSource(const Table& loaded, const std::vector<Row>& rows) {
    Table built;
    for (const auto& row : rows) {
      const std::string text = built.index.NormalizeText(row.original);
      built.Add(row.primary_key, text, text, row.original);
    }
    EXPECT_EQ(loaded.index.TermCount(), built.index.TermCount());
    for (const auto& row : rows) {
      SCOPED_TRACE(row.primary_key);
      EXPECT_EQ(loaded.TextOf(row.primary_key), built.TextOf(row.primary_key));
      for (const auto& term : mygramdb::utils::GenerateHybridNgrams(built.index.NormalizeText(row.original), 2, 1)) {
        EXPECT_EQ(loaded.index.SearchAnd({term}), built.index.SearchAnd({term})) << term;
      }
    }
  }

  std::string path_;
  config::Config config_;
  bool validated_ = false;
  bool installed_ = false;
};

TEST_P(DumpTextConversionTest, RebuildsATableFromItsOriginalTexts) {
  Table source;
  for (const auto& row : KanaRows()) {
    source.Add(row.primary_key, row.older_text, row.older_text, row.original);
  }
  Write(source);
  RecordForm(1);
  const std::string before = FileBytes();

  Table live;
  FillLive(live);
  mygramdb::testing::LogCapture log;
  const auto result = Read(live);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_TRUE(installed_);
  EXPECT_EQ(live.store.Size(), KanaRows().size());
  ExpectSameAsBuiltFromSource(live, KanaRows());
  EXPECT_EQ(live.store.GetOriginalText(*live.store.GetDocId("voiced")), "ガラス");
  EXPECT_NE(log.Text().find(kConvertedEvent), std::string::npos);
  EXPECT_EQ(FileBytes(), before) << "a load must not rewrite the dump";
}

TEST_P(DumpTextConversionTest, ConvertsOnEveryLoadUntilTheDumpIsSavedOver) {
  Table source;
  for (const auto& row : KanaRows()) {
    source.Add(row.primary_key, row.older_text, row.older_text, row.original);
  }
  Write(source);
  RecordForm(1);

  const auto load_converts = [this](Table& live) {
    mygramdb::testing::LogCapture log;
    const auto result = Read(live);
    EXPECT_TRUE(result) << result.error().message();
    return log.Text().find(kConvertedEvent) != std::string::npos;
  };
  Table first;
  EXPECT_TRUE(load_converts(first));
  Table second;
  EXPECT_TRUE(load_converts(second));

  Write(second);
  Table third;
  EXPECT_FALSE(load_converts(third));
  ExpectSameAsBuiltFromSource(third, KanaRows());
}

TEST_P(DumpTextConversionTest, RebuildsFromNormalizedTextsWhenNoOriginalIsStored) {
  Table source;
  for (const auto& row : KanaRows()) {
    source.Add(row.primary_key, row.older_text, row.older_text, "");
  }
  Write(source);
  RecordForm(1);

  Table live;
  const auto result = Read(live);
  ASSERT_TRUE(result) << result.error().message();
  ExpectSameAsBuiltFromSource(live, KanaRows());
}

TEST_P(DumpTextConversionTest, KeepsPostingsNoFormChangesWhenATextIsMissing) {
  Table source;
  source.Add("textless", "glass", "", "");
  // Shorter than an n-gram, so only its stored text shows the older form.
  source.Add("short", "ｶ", "ｶ", "カ");
  Write(source);
  RecordForm(1);

  Table live;
  const auto result = Read(live);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(live.index.SearchAnd({"gl"}), (std::vector<DocId>{1}));
  EXPECT_EQ(live.TextOf("short"), "カ");
  EXPECT_FALSE(live.TextOf("textless").has_value());
}

TEST_P(DumpTextConversionTest, RefusesATableWhoseTextCannotBeDetermined) {
  for (const bool nfkc : {true, false}) {
    SCOPED_TRACE(nfkc);
    Table source(nfkc);
    // Under NFKC a stored normalized text is enough, so only a missing one is refused.
    source.Add("kana", "ｶﾒﾗ", nfkc ? "" : "ｶﾒﾗ", "");
    Write(source);
    RecordForm(1);

    Table live(nfkc);
    FillLive(live);
    const auto result = Read(live);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
    EXPECT_EQ(result.error().message(),
              "dump was written with an older text normalization and does not hold the text needed to convert it; "
              "rebuild from the source database");
    EXPECT_TRUE(validated_) << "a dump the caller refuses must not pay for the conversion";
    ExpectLiveUntouched(live);
  }
}

TEST_P(DumpTextConversionTest, LeavesUnaffectedTablesAsTheyWereRead) {
  struct Case {
    std::string name;
    std::string width;
    uint32_t form;
    std::string text;
  };
  // Postings that no text accounts for show whether the index was built again.
  for (const auto& test_case :
       {Case{"no width variant", "narrow", 1, "glass"}, Case{"keep", "keep", 1, "ｶﾒﾗ"}, Case{"wide", "wide", 1, "ｶﾒﾗ"},
        Case{"current form", "narrow", kTextNormalizationForm, "ｶﾒﾗ"}}) {
    SCOPED_TRACE(test_case.name);
    Table source(true, test_case.width);
    source.Add("row", test_case.text + " marker", test_case.text, test_case.text);
    Write(source);
    RecordForm(test_case.form);

    Table live(true, test_case.width);
    mygramdb::testing::LogCapture log;
    const auto result = Read(live);
    ASSERT_TRUE(result) << result.error().message();
    EXPECT_EQ(live.TextOf("row"), test_case.text);
    EXPECT_EQ(live.index.Count("ma"), 1U);
    EXPECT_EQ(log.Text().find(kConvertedEvent), std::string::npos);
  }
}

TEST_P(DumpTextConversionTest, StopsAtEveryBatchWhenCancelled) {
  Table source;
  for (const auto& row : KanaRows()) {
    source.Add(row.primary_key, row.older_text, row.older_text, row.original);
  }
  Write(source);
  RecordForm(1);

  // One batch decides and one converts.
  for (int stop_at = 1; stop_at <= 2; ++stop_at) {
    SCOPED_TRACE(stop_at);
    Table live;
    FillLive(live);
    int seen = 0;
    const auto result = Read(live, {}, [&] { return validated_ && ++seen == stop_at; });
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), ErrorCode::kCancelled);
    ExpectLiveUntouched(live);
  }
}

TEST_P(DumpTextConversionTest, CancelledDuringTheFirstBatchStopsBeforeTheSecond) {
  constexpr int kOneMoreThanABatch = 25001;
  Table source;
  for (int row = 0; row < kOneMoreThanABatch; ++row) {
    source.Add(std::to_string(row), "ｶﾞ", "ｶﾞ", "ガ");
  }
  Write(source);
  RecordForm(1);

  // Two batches decide and two convert; the request comes once the first of those has begun.
  constexpr int kLastCheck = 4;
  Table live;
  FillLive(live);
  int seen = 0;
  const auto result = Read(live, {}, [&] { return validated_ && ++seen == kLastCheck; });
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kCancelled);
  ExpectLiveUntouched(live);

  seen = 0;
  Table complete;
  const auto uncancelled = Read(complete, {}, [&] {
    seen += validated_ ? 1 : 0;
    return false;
  });
  ASSERT_TRUE(uncancelled) << uncancelled.error().message();
  EXPECT_EQ(seen, kLastCheck);
}

TEST_P(DumpTextConversionTest, HoldsTheConvertedTablesToTheRestoreBudget) {
  // The dumped index is empty, so only the rebuilt one takes real memory.
  Table source;
  Table built;
  for (int i = 0; i < 500; ++i) {
    std::vector<uint32_t> kanji;
    for (uint32_t j = 0; j < 20; ++j) {
      kanji.push_back(0x4E00 + static_cast<uint32_t>(i) * 20 + j);
    }
    const std::string rest = mygramdb::utils::CodepointsToUtf8(kanji);
    const std::string original = "ガ" + rest;
    const std::string text = built.index.NormalizeText(original);
    source.Add(std::to_string(i), "", "ｶﾞ" + rest, original);
    built.Add(std::to_string(i), text, text, original);
  }
  Write(source);
  RecordForm(1);

  const uint64_t index_memory = built.index.MemoryUsage();
  const uint64_t enough = 2 * (built.store.MemoryUsage() + index_memory);
  const uint64_t too_little = built.store.MemoryUsage() + index_memory / 2;
  for (const uint64_t budget : {too_little, enough}) {
    SCOPED_TRACE(budget);
    Table live;
    FillLive(live);
    const auto result = Read(live, {budget, budget});
    if (budget == enough) {
      EXPECT_TRUE(result) << result.error().message();
      continue;
    }
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), ErrorCode::kStorageDumpReadError);
    EXPECT_NE(result.error().message().find("converted"), std::string::npos) << result.error().message();
    ExpectLiveUntouched(live);
  }
}

TEST_P(DumpTextConversionTest, RefusesAFormNewerThanItsOwn) {
  Table source;
  source.Add("row", "glass", "glass", "glass");
  Write(source);
  RecordForm(kTextNormalizationForm + 1);

  Table live;
  FillLive(live);
  const auto result = Read(live);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
  EXPECT_FALSE(validated_);
  ExpectLiveUntouched(live);
}

INSTANTIATE_TEST_SUITE_P(Containers, DumpTextConversionTest, ::testing::Bool(),
                         [](const auto& info) { return info.param ? "V1" : "V2"; });

TEST(CompatibilityMetadataFormTest, OnlyVersionThreeRecordsAForm) {
  config::Config config;
  std::ostringstream current;
  ASSERT_TRUE(dump_v1::SerializeCompatibilityMetadata(current, config, "uuid"));
  std::string bytes = current.str();
  EXPECT_EQ(bytes.substr(0, 4), std::string("\x03\0\0\0", 4));

  const auto form_of = [](const std::string& encoded) {
    std::istringstream input(encoded);
    config::Config loaded;
    DumpSourceIdentity identity;
    uint32_t form = 99;
    EXPECT_TRUE(dump_v1::DeserializeCompatibilityMetadata(input, loaded, &identity, &form));
    EXPECT_EQ(identity.recorded, encoded[0] != 1);
    return form;
  };
  EXPECT_EQ(form_of(bytes), kTextNormalizationForm);

  bytes.resize(bytes.size() - sizeof(uint32_t));
  bytes[0] = 2;
  EXPECT_EQ(form_of(bytes), 1U);
  bytes.resize(bytes.size() - sizeof(uint32_t) - std::string("uuid").size());
  bytes[0] = 1;
  EXPECT_EQ(form_of(bytes), 1U);
}

}  // namespace
}  // namespace mygramdb::storage
