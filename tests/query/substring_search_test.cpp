/**
 * @file substring_search_test.cpp
 * @brief The short-term text scan selects exactly the documents std::string::find selects
 */

#include "query/substring_search.h"

#include <gtest/gtest.h>

#include <random>
#include <string>
#include <utility>
#include <vector>

#include "storage/document_store.h"

namespace mygramdb::query {
namespace {

std::string RandomText(std::mt19937& rng, size_t max_length) {
  // Characters of one to four bytes, several sharing their lead or last bytes.
  static const std::vector<std::string> kCharacters = {"a",  "b",  " ",  "é",  "ア", "ァ", "イ", "カ",
                                                       "ガ", "キ", "あ", "猫", "犬", "描", "😀", "😁"};
  std::string text;
  for (size_t length = rng() % (max_length + 1); length > 0; --length) {
    text += kCharacters[rng() % kCharacters.size()];
  }
  return text;
}

TEST(SubstringSearchTest, ContainsBytesAtTheEdges) {
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"", ""},           {"a", ""},          {"", "a"},          {"a", "ab"},      {"カ", "カキ"},  {"ab", "b"},
      {"アイカ", "カ"},   {"カアイ", "カ"},   {"アイウ", "カ"},   {"aab", "ab"},    {"aaab", "aab"}, {"abab", "bab"},
      {"カカキ", "カキ"}, {"カキカ", "キカ"}, {"カカカ", "カカ"}, {"😁😀", "😀"},   {"😁😁", "😀"},  {"a😀", "😀a"},
      {"猫描", "描"},     {"abc", "abc"},     {"abd", "abc"},     {"ァアァ", "ア"},
  };
  for (const auto& [text, term] : cases) {
    SCOPED_TRACE("'" + text + "' contains '" + term + "'");
    EXPECT_EQ(ContainsBytes(text, term), text.find(term) != std::string::npos);
  }
}

/// The first byte of the term picks the search, so terms mix ASCII and other characters both ways round.
TEST(SubstringSearchTest, ContainsBytesWithTermsThatChangeScript) {
  const std::vector<std::string> texts = {"aカ", "カa", "aカa",   "カaカ",  "bカ", "カb",
                                          "aキ", "キa", "aaカカ", "カカaa", "a カ"};
  const std::vector<std::string> terms = {"aカ", "カa", "aカa", "カaカ", "aaカ", "カカa"};
  for (const auto& text : texts) {
    for (const auto& term : terms) {
      SCOPED_TRACE("'" + text + "' contains '" + term + "'");
      EXPECT_EQ(ContainsBytes(text, term), text.find(term) != std::string::npos);
    }
  }
}

TEST(SubstringSearchTest, SelectsTheDocumentsFindSelects) {
  std::mt19937 rng(20);
  size_t matched = 0;
  // Few removals keep the DocID range dense; removing most documents makes the walk sparse.
  for (const unsigned kept_of_ten : {9U, 1U}) {
    SCOPED_TRACE(kept_of_ten);
    storage::DocumentStore store;
    std::vector<std::pair<storage::DocId, std::string>> live;
    for (int i = 0; i < 3000; ++i) {
      const std::string text = RandomText(rng, 12);
      const auto doc_id = store.AddDocument(std::to_string(i), {}, text);
      ASSERT_TRUE(doc_id.has_value());
      if (rng() % 10 < kept_of_ten) {
        live.emplace_back(*doc_id, text);
      } else {
        ASSERT_TRUE(store.RemoveDocument(*doc_id));
      }
    }
    for (int i = 0; i < 300; ++i) {
      const std::string term = RandomText(rng, 3);
      SCOPED_TRACE("term '" + term + "'");
      std::vector<storage::DocId> expected;
      for (const auto& [doc_id, text] : live) {
        if (!term.empty() && text.find(term) != std::string::npos) {
          expected.push_back(doc_id);
        }
      }
      matched += expected.size();
      EXPECT_EQ(SearchNormalizedSubstring(term, store), expected);
      EXPECT_EQ(SearchNormalizedSubstring(term, store, 7), expected);
    }
  }
  EXPECT_GT(matched, 0U);
}

}  // namespace
}  // namespace mygramdb::query
