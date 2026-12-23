/**
 * @file search_pipeline_kana_width_test.cpp
 * @brief A voiced kana and its unvoiced base are different characters in every width setting
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "server/search_pipeline.h"
#include "server/server_types.h"
#include "storage/document_store.h"
#include "utils/string_utils.h"

namespace mygramdb::server::search_pipeline {

namespace {

using PrimaryKeys = std::vector<std::string>;

/// One table holding voiced, unvoiced and halfwidth spellings.
class KanaTable {
 public:
  KanaTable(const std::string& width, int ngram_size, int kanji_ngram_size)
      : index_(ngram_size, kanji_ngram_size, /*roaring_threshold=*/0.18, /*cross_boundary_ngrams=*/true,
               /*normalize_nfkc=*/true, width),
        ngram_size_(ngram_size),
        kanji_ngram_size_(kanji_ngram_size) {
    config_.bm25.enable = true;
  }

  storage::DocId Add(const std::string& primary_key, const std::string& text) {
    const std::string normalized = index_.NormalizeText(text);
    const auto doc_id = doc_store_.AddDocument(primary_key, {}, normalized, text);
    EXPECT_TRUE(doc_id.has_value());
    index_.AddDocument(*doc_id, normalized);
    stats_.doc_count.fetch_add(1);
    stats_.total_doc_length.fetch_add(mygram::utils::CountCodePoints(normalized));
    return *doc_id;
  }

  void AddStandardDocuments() {
    for (const char* text : {"ガラス", "カラス", "パズル", "パス", "アガル", "ハ", "ｶﾞﾗｽ"}) {
      Add(text, text);
    }
  }

  /// Synonyms are normalized with the table's own settings, as at startup.
  void LoadSynonyms(const std::string& line) {
    const auto path =
        std::filesystem::temp_directory_path() / ("mygramdb_kana_synonyms_" + std::to_string(::getpid()) + ".tsv");
    std::ofstream(path) << line << '\n';
    const auto loaded =
        synonyms_.LoadFromFile(path.string(), [this](std::string_view text) { return index_.NormalizeText(text); });
    std::filesystem::remove(path);
    ASSERT_TRUE(loaded.has_value());
  }

  static query::Query MakeQuery(const std::string& text) {
    query::Query query;
    query.type = query::QueryType::SEARCH;
    query.table = "test";
    query.search_text = text;
    query.limit = 100;
    return query;
  }

  FullPipelineOutput Run(const query::Query& query) {
    FullPipelineParams params;
    params.current_index = &index_;
    params.current_doc_store = &doc_store_;
    params.full_config = &config_;
    params.synonym_dict = synonyms_.IsEmpty() ? nullptr : &synonyms_;
    params.ngram_size = ngram_size_;
    params.kanji_ngram_size = kanji_ngram_size_;
    params.cross_boundary_ngrams = true;
    params.bm25_stats = &stats_;
    auto output = ExecuteFullPipeline(query, params);
    EXPECT_TRUE(output.has_value()) << query.search_text << ": " << (output ? "" : output.error().message());
    return output ? std::move(*output) : FullPipelineOutput{};
  }

  PrimaryKeys KeysOf(const std::vector<storage::DocId>& doc_ids) {
    PrimaryKeys keys;
    for (const auto doc_id : doc_ids) {
      keys.push_back(doc_store_.GetPrimaryKey(doc_id).value_or("missing"));
    }
    return keys;
  }

  PrimaryKeys Search(const query::Query& query) {
    auto keys = KeysOf(Run(query).results);
    std::sort(keys.begin(), keys.end());
    return keys;
  }
  PrimaryKeys Search(const std::string& text) { return Search(MakeQuery(text)); }

  PrimaryKeys SearchByRelevance(const std::string& text) {
    query::Query query = MakeQuery(text);
    query.order_by = query::OrderByClause{"_score", query::SortOrder::DESC};
    auto output = Run(query);
    RelevanceSortParams params;
    params.index = &index_;
    params.doc_store = &doc_store_;
    params.full_config = &config_;
    params.bm25_stats = &stats_;
    params.ngram_size = ngram_size_;
    params.kanji_ngram_size = kanji_ngram_size_;
    params.cross_boundary_ngrams = true;
    const auto ordered =
        ScoreAndSortByRelevance(query, output.results, output.all_search_terms, output.term_infos, params);
    EXPECT_TRUE(ordered.has_value());
    return ordered ? KeysOf(*ordered) : PrimaryKeys{};
  }

  std::string Highlight(const std::string& text, storage::DocId doc_id) {
    query::Query query = MakeQuery(text);
    query.highlight.emplace();
    const auto snippets = GenerateHighlightSnippets(query, {text}, {doc_id}, &index_, &doc_store_,
                                                    synonyms_.IsEmpty() ? nullptr : &synonyms_);
    EXPECT_EQ(snippets.size(), 1U);
    return snippets.empty() ? std::string{} : snippets.front();
  }

  config::Config& config() { return config_; }

 private:
  index::Index index_;
  storage::DocumentStore doc_store_;
  query::SynonymDictionary synonyms_;
  config::Config config_;
  BM25Stats stats_;
  int ngram_size_;
  int kanji_ngram_size_;
};

PrimaryKeys Sorted(PrimaryKeys keys) {
  std::sort(keys.begin(), keys.end());
  return keys;
}

}  // namespace

// ngram_size, kanji_ngram_size, verify_text
class KanaWidthSearchTest : public ::testing::TestWithParam<std::tuple<std::pair<int, int>, const char*>> {};

TEST_P(KanaWidthSearchTest, NarrowSelectsWhatKeepSelects) {
  const auto& [ngram_sizes, verify_text] = GetParam();
  KanaTable narrow("narrow", ngram_sizes.first, ngram_sizes.second);
  KanaTable keep("keep", ngram_sizes.first, ngram_sizes.second);
  for (KanaTable* table : {&narrow, &keep}) {
    table->config().memory.verify_text = verify_text;
    table->AddStandardDocuments();
  }

  for (const char* text : {"カ", "ガ", "ｶﾞ", "ハ", "カラ", "ガラ", "ｶﾞﾗ", "アカ", "パス", "パズ"}) {
    EXPECT_EQ(narrow.Search(text), keep.Search(text)) << text;
  }
  EXPECT_EQ(narrow.Search("カ"), PrimaryKeys{"カラス"});
  EXPECT_EQ(narrow.Search("ハ"), PrimaryKeys{"ハ"});
  for (const char* voiced : {"ガ", "ｶﾞ"}) {
    EXPECT_EQ(narrow.Search(voiced), Sorted({"ガラス", "アガル", "ｶﾞﾗｽ"})) << voiced;
  }
}

INSTANTIATE_TEST_SUITE_P(NgramSizesAndVerification, KanaWidthSearchTest,
                         ::testing::Combine(::testing::Values(std::pair{1, 1}, std::pair{2, 1}, std::pair{2, 2},
                                                              std::pair{3, 2}),
                                            ::testing::Values("off", "ascii", "all")));

TEST(KanaWidthTest, NotKeepsDocumentsHoldingOnlyTheVoicedKana) {
  KanaTable table("narrow", 2, 1);
  table.AddStandardDocuments();
  query::Query query = KanaTable::MakeQuery("ラス");
  query.not_terms = {"カ"};
  EXPECT_EQ(table.Search(query), Sorted({"ガラス", "ｶﾞﾗｽ"}));
  EXPECT_EQ(table.Search("ラス AND NOT カ"), Sorted({"ガラス", "ｶﾞﾗｽ"}));
}

TEST(KanaWidthTest, FuzzyCountsAVoicedKanaAsOneEdit) {
  KanaTable table("narrow", 2, 1);
  table.config().memory.verify_text = "all";
  table.Add("voiced", "アイガエオ");
  query::Query query = KanaTable::MakeQuery("アイキエオ");
  query.fuzzy_max_distance = 1;
  EXPECT_EQ(table.Search(query), PrimaryKeys{"voiced"});
}

TEST(KanaWidthTest, HighlightMarksOnlyTheKanaThatMatched) {
  KanaTable table("narrow", 2, 1);
  const auto fullwidth = table.Add("fullwidth", "ガとカ");
  const auto halfwidth = table.Add("halfwidth", "ｶﾞとｶ");
  const auto combining = table.Add("combining", "カ\u3099とカ");
  EXPECT_EQ(table.Highlight("カ", fullwidth), "ガと<em>カ</em>");
  EXPECT_EQ(table.Highlight("カ", halfwidth), "ｶﾞと<em>ｶ</em>");
  EXPECT_EQ(table.Highlight("カ", combining), "カ\u3099と<em>カ</em>");
  EXPECT_EQ(table.Highlight("ガ", fullwidth), "<em>ガ</em>とカ");
  EXPECT_EQ(table.Highlight("ガ", halfwidth), "<em>ｶﾞ</em>とｶ");
  EXPECT_EQ(table.Highlight("ガ", combining), "<em>カ\u3099</em>とカ");
}

TEST(KanaWidthTest, SynonymsDistinguishVoicedKana) {
  KanaTable table("narrow", 2, 1);
  table.AddStandardDocuments();
  const auto bird = table.Add("鳥", "黒い鳥");
  table.LoadSynonyms("ｶﾗｽ\t鳥");
  EXPECT_EQ(table.Search("カラス"), Sorted({"カラス", "鳥"}));
  EXPECT_EQ(table.Search("ガラス"), Sorted({"ガラス", "ｶﾞﾗｽ"}));
  EXPECT_EQ(table.Highlight("カラス", bird), "黒い<em>鳥</em>");
}

TEST(KanaWidthTest, RelevanceDoesNotCountVoicedKanaForTheUnvoicedTerm) {
  KanaTable table("narrow", 2, 1);
  table.Add("once", "カとガガガガ");
  table.Add("twice", "カとカとタタ");
  table.Add("other", "タタタタ");
  EXPECT_EQ(table.SearchByRelevance("カ"), (PrimaryKeys{"twice", "once"}));
}

}  // namespace mygramdb::server::search_pipeline
