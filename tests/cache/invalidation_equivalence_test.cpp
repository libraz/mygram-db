/**
 * @file invalidation_equivalence_test.cpp
 * @brief A row change invalidates exactly the entries a full comparison of both texts' n-grams selects
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <iterator>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "cache/cache_key.h"
#include "cache/invalidation_manager.h"
#include "cache/query_cache.h"
#include "support/cache_registration.h"
#include "utils/string_utils.h"

namespace mygramdb::cache {
namespace {

using Characters = std::vector<std::string>;

/// Sorted n-grams present in exactly one of the texts.
std::vector<std::string> ReferenceChangedNgrams(const std::string& old_text, const std::string& new_text,
                                                const NgramSetting& setting) {
  const auto ngrams = [&setting](const std::string& text) {
    const auto& [ngram_size, kanji_ngram_size, cross_boundary] = setting;
    const auto list = mygram::utils::GenerateHybridNgrams(text, ngram_size, kanji_ngram_size, cross_boundary);
    return std::set<std::string>(list.begin(), list.end());
  };
  const auto old_ngrams = ngrams(old_text);
  const auto new_ngrams = ngrams(new_text);
  std::vector<std::string> changed;
  std::set_symmetric_difference(old_ngrams.begin(), old_ngrams.end(), new_ngrams.begin(), new_ngrams.end(),
                                std::back_inserter(changed));
  return changed;
}

/// Characters repeat often, so an edit also removes or adds n-grams that occur elsewhere in the text.
const std::vector<Characters>& Scripts() {
  static const std::vector<Characters> kScripts = {
      {"a", "b", "c", " "},
      {"あ", "い", "ア", "ー"},
      {"東", "京", "都", "𠮷"},
      {"a", "b", "あ", "ア", "東", "京", "𠮷", "😀"},
      {"a", "東", "あ", "\xFF", "\xE6\x9D"},
  };
  return kScripts;
}

enum class Change { kInsert, kDelete, kRewrite, kAppend, kPrepend, kInsertInside, kRemoveInside, kReplaceOne, kNone };
constexpr Change kChanges[] = {Change::kInsert,       Change::kDelete,     Change::kRewrite,
                               Change::kAppend,       Change::kPrepend,    Change::kInsertInside,
                               Change::kRemoveInside, Change::kReplaceOne, Change::kNone};

class RandomTexts {
 public:
  explicit RandomTexts(const Characters& characters) : characters_(characters) {}

  Characters Text(size_t length) {
    Characters text;
    for (size_t i = 0; i < length; ++i) {
      text.push_back(characters_[Below(characters_.size())]);
    }
    return text;
  }

  Characters Changed(const Characters& old_text, Change change) {
    Characters text = old_text;
    const auto at = [&text](size_t index) { return text.begin() + static_cast<std::ptrdiff_t>(index); };
    const auto added = Text(1 + Below(3));
    switch (change) {
      case Change::kInsert:
      case Change::kRewrite:
        return Text(Below(old_text.size() + 4));
      case Change::kDelete:
        return {};
      case Change::kAppend:
        text.insert(text.end(), added.begin(), added.end());
        break;
      case Change::kPrepend:
        text.insert(text.begin(), added.begin(), added.end());
        break;
      case Change::kInsertInside:
        text.insert(at(Below(text.size() + 1)), added.begin(), added.end());
        break;
      case Change::kRemoveInside:
        if (!text.empty()) {
          const size_t begin = Below(text.size());
          text.erase(at(begin), at(std::min(text.size(), begin + added.size())));
        }
        break;
      case Change::kReplaceOne:
        if (!text.empty()) {
          text[Below(text.size())] = added.front();
        }
        break;
      case Change::kNone:
        break;
    }
    return text;
  }

  size_t Below(size_t bound) { return random_() % bound; }

 private:
  const Characters& characters_;
  std::mt19937 random_{20240607};
};

std::string Join(const Characters& characters) {
  std::string text;
  for (const auto& character : characters) {
    text += character;
  }
  return text;
}

TEST(InvalidationEquivalenceTest, RandomChangesInvalidateWhatAFullComparisonSelects) {
  // Sizes in use, both orders of the two sizes, and one size above the packed limit.
  constexpr std::pair<int, int> kSizes[] = {{1, 1}, {2, 1}, {2, 2}, {3, 1}, {3, 2}, {1, 2}, {3, 3}, {4, 2}};
  constexpr size_t kEntries = 60;
  constexpr int kRounds = 12;
  size_t compared = 0;
  size_t invalidating = 0;

  for (const auto& script : Scripts()) {
    RandomTexts texts(script);
    for (const auto& [ngram_size, kanji_ngram_size] : kSizes) {
      for (const bool cross_boundary : {true, false}) {
        const NgramSetting setting{ngram_size, kanji_ngram_size, cross_boundary};
        // A second setting stands for entries cached before the table's setting changed.
        const NgramSetting earlier{2, 1, !cross_boundary};
        QueryCache cache(1024 * 1024, 0.0);
        InvalidationManager manager(&cache);
        for (size_t entry = 0; entry < kEntries; ++entry) {
          const auto& [size, kanji_size, cross] = entry % 5 == 0 ? earlier : setting;
          CacheMetadata metadata;
          metadata.table = "posts";
          metadata.ngrams =
              mygram::utils::GenerateHybridNgrams(Join(texts.Text(1 + texts.Below(6))), size, kanji_size, cross);
          mygram::utils::DeduplicateSorted(metadata.ngrams);
          metadata.ngram_size = size;
          metadata.kanji_ngram_size = kanji_size;
          metadata.cross_boundary_ngrams = cross;
          mygramdb::testing::RegisterResidentEntry(manager, CacheKeyGenerator::Generate("q" + std::to_string(entry)),
                                                   metadata);
        }

        for (const Change change : kChanges) {
          for (int round = 0; round < kRounds; ++round) {
            // Short texts reach below one window; the last round is longer than any stack buffer.
            const size_t length = round == kRounds - 1 ? 150 : texts.Below(9);
            const Characters old_characters = change == Change::kInsert ? Characters{} : texts.Text(length);
            const std::string old_text = Join(old_characters);
            const std::string new_text =
                change == Change::kInsert ? Join(texts.Text(length)) : Join(texts.Changed(old_characters, change));

            const ChangedNgrams reference = {{setting, ReferenceChangedNgrams(old_text, new_text, setting)},
                                             {earlier, ReferenceChangedNgrams(old_text, new_text, earlier)}};
            ASSERT_EQ(manager.PrecomputeChangedNgrams("posts", old_text, new_text, ngram_size, kanji_ngram_size,
                                                      cross_boundary),
                      reference)
                << "'" << old_text << "' -> '" << new_text << "'";
            const auto expected = manager.InvalidateAffectedEntryIdentities(
                "posts", old_text, new_text, ngram_size, kanji_ngram_size, cross_boundary, false, &reference);
            ASSERT_EQ(manager.InvalidateAffectedEntryIdentities("posts", old_text, new_text, ngram_size,
                                                                kanji_ngram_size, cross_boundary),
                      expected)
                << "'" << old_text << "' -> '" << new_text << "'";
            ++compared;
            invalidating += expected.empty() ? 0 : 1;
          }
        }
      }
    }
  }
  EXPECT_EQ(compared, 8640U);
  EXPECT_GT(invalidating, compared / 2) << "most changes must reach an entry for the comparison to mean anything";
  RecordProperty("compared", static_cast<int>(compared));
  RecordProperty("invalidating", static_cast<int>(invalidating));
}

}  // namespace
}  // namespace mygramdb::cache
