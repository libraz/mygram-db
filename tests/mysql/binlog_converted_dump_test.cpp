/**
 * @file binlog_converted_dump_test.cpp
 * @brief Rows replicated onto a table restored from a dump with the older text normalization
 */

#ifdef USE_MYSQL

#include <gtest/gtest.h>
#include <unistd.h>
#include <zlib.h>

#include <algorithm>
#include <cstdint>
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
#include "mysql/binlog_event_processor.h"
#include "mysql/binlog_reader.h"
#include "storage/document_store.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "utils/binary_io.h"
#include "utils/string_utils.h"

namespace mygramdb::mysql {
namespace {

constexpr int kNgramSize = 2;
constexpr int kKanjiNgramSize = 1;
constexpr const char* kTableName = "articles";

struct Table {
  index::Index index{kNgramSize, kKanjiNgramSize, index::kDefaultRoaringThreshold, true, true, "narrow", false};
  storage::DocumentStore store;

  void Add(const std::string& primary_key, const std::string& normalized, const std::string& original) {
    const auto doc_id = store.AddDocument(primary_key, {}, normalized, original);
    ASSERT_TRUE(doc_id);
    index.AddDocument(*doc_id, normalized);
  }

  /// Primary keys of the documents that hold every n-gram of @p query.
  std::vector<std::string> Find(const std::string& query) const {
    std::vector<std::string> keys;
    const auto terms = mygramdb::utils::GenerateHybridNgrams(index.NormalizeText(query), kNgramSize, kKanjiNgramSize);
    for (const auto doc_id : index.SearchAnd(terms)) {
      keys.push_back(store.GetPrimaryKey(doc_id).value_or("(removed)"));
    }
    return keys;
  }
};

class BinlogConvertedDumpTest : public ::testing::Test {
 protected:
  void SetUp() override {
    path_ =
        (std::filesystem::temp_directory_path() / ("binlog_converted_" + std::to_string(getpid()) + ".dmp")).string();
    table_config_.name = kTableName;
    table_config_.primary_key = "id";
    table_config_.text_source.column = "content";
    config_.tables.push_back(table_config_);
  }

  void TearDown() override { std::filesystem::remove(path_); }

  /// Restore rows of (primary key, original text, text in the older form) through a dump that records that form.
  void RestoreOlderDump(const std::vector<std::vector<std::string>>& rows) {
    Table older;
    for (const auto& row : rows) {
      older.Add(row[0], row[2], row[1]);
    }
    ASSERT_TRUE(storage::dump_v1::WriteDumpV1(path_, "gtid", config_, {{kTableName, {&older.index, &older.store}}}));
    RecordOlderForm();

    std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> contexts{
        {kTableName, {&table_.index, &table_.store}}};
    config::Config loaded_config;
    std::string gtid;
    const auto loaded = storage::dump_v2::ReadDump(path_, gtid, loaded_config, contexts);
    ASSERT_TRUE(loaded) << loaded.error().message();
    ASSERT_EQ(table_.store.Size(), rows.size());
  }

  bool Apply(const BinlogEvent& event) {
    return BinlogEventProcessor::ProcessEvent(event, table_.index, table_.store, table_config_, config::MysqlConfig{});
  }

  /// The table equals one built from @p rows of (primary key, original text), with no posting left over.
  void ExpectSameAsBuiltFrom(const std::vector<std::pair<std::string, std::string>>& rows) const {
    Table built;
    for (const auto& [primary_key, original] : rows) {
      built.Add(primary_key, built.index.NormalizeText(original), original);
    }
    EXPECT_EQ(table_.store.Size(), rows.size());
    const auto actual = table_.index.GetStatistics();
    const auto expected = built.index.GetStatistics();
    EXPECT_EQ(actual.total_terms, expected.total_terms);
    EXPECT_EQ(actual.total_postings, expected.total_postings);
    for (const auto& [primary_key, original] : rows) {
      SCOPED_TRACE(primary_key);
      const auto doc_id = table_.store.GetDocId(primary_key);
      ASSERT_TRUE(doc_id.has_value());
      const std::string normalized = built.index.NormalizeText(original);
      EXPECT_EQ(table_.store.GetNormalizedText(*doc_id), normalized);
      for (const auto& term : mygramdb::utils::GenerateHybridNgrams(normalized, kNgramSize, kKanjiNgramSize)) {
        const auto holders = table_.index.SearchAnd({term});
        EXPECT_NE(std::find(holders.begin(), holders.end(), *doc_id), holders.end()) << term;
      }
    }
  }

  Table table_;
  config::TableConfig table_config_;

 private:
  void RecordOlderForm() const {
    std::string bytes;
    {
      std::ifstream input(path_, std::ios::binary);
      bytes.assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    }
    std::ostringstream metadata;
    ASSERT_TRUE(storage::dump_v1::SerializeCompatibilityMetadata(metadata, config_));
    const size_t at = bytes.find(metadata.str());
    ASSERT_NE(at, std::string::npos);
    // The form is the last field of the metadata; 1 is the older one.
    Put(bytes, at + metadata.str().size() - sizeof(uint32_t), 1);
    const auto crc_at = static_cast<size_t>(storage::dump_v1::kHeaderFileCRC32Offset);
    Put(bytes, crc_at, 0);
    Put(bytes, crc_at,
        static_cast<uint32_t>(crc32(0, reinterpret_cast<const Bytef*>(bytes.data()), static_cast<uInt>(bytes.size()))));
    std::ofstream(path_, std::ios::binary | std::ios::trunc) << bytes;
  }

  static void Put(std::string& bytes, size_t offset, uint32_t value) {
    std::ostringstream encoded;
    ASSERT_TRUE(mygramdb::utils::WriteBinary(encoded, value));
    bytes.replace(offset, sizeof(value), encoded.str());
  }

  std::string path_;
  config::Config config_;
};

TEST_F(BinlogConvertedDumpTest, ReplicatedChangesLeaveNoPostingOfTheOlderForm) {
  RestoreOlderDump({{"kept", "ガラス", "ｶﾞﾗｽ"},
                    {"updated", "ガラス", "ｶﾞﾗｽ"},
                    {"voiced", "ハス", "ﾊｽ"},
                    {"deleted", "ガラス", "ｶﾞﾗｽ"}});

  // Before any change, restored rows are found in the current form.
  EXPECT_EQ(table_.Find("ガラス"), (std::vector<std::string>{"kept", "updated", "deleted"}));
  EXPECT_EQ(table_.Find("ハス"), (std::vector<std::string>{"voiced"}));

  ASSERT_TRUE(Apply(BinlogEvent::CreateUpdate(kTableName, "updated", "カメラ", "ガラス")));
  ASSERT_TRUE(Apply(BinlogEvent::CreateUpdate(kTableName, "voiced", "バス", "ハス")));
  ASSERT_TRUE(Apply(BinlogEvent::CreateDelete(kTableName, "deleted", "ガラス")));
  ASSERT_TRUE(Apply(BinlogEvent::CreateInsert(kTableName, "fullwidth", "ガラス")));
  ASSERT_TRUE(Apply(BinlogEvent::CreateInsert(kTableName, "halfwidth", "ｶﾞﾗｽ")));

  // One query finds the restored row and the replicated ones, however either side writes the kana.
  const std::vector<std::string> glass{"kept", "fullwidth", "halfwidth"};
  EXPECT_EQ(table_.Find("ガラス"), glass);
  EXPECT_EQ(table_.Find("ｶﾞﾗｽ"), glass);
  EXPECT_EQ(table_.Find("バス"), (std::vector<std::string>{"voiced"}));
  EXPECT_TRUE(table_.Find("ハス").empty()) << "a change of voicing alone was not taken as a text change";

  ExpectSameAsBuiltFrom(
      {{"kept", "ガラス"}, {"updated", "カメラ"}, {"voiced", "バス"}, {"fullwidth", "ガラス"}, {"halfwidth", "ｶﾞﾗｽ"}});
}

}  // namespace
}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
