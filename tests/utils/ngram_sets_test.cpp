/**
 * @file ngram_sets_test.cpp
 * @brief The distinct n-grams of a text and their difference between two texts
 */

#include "utils/ngram_sets.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <random>
#include <string>
#include <vector>

#include "utils/string_utils.h"

namespace mygramdb::utils {
namespace {

using Ngrams = std::vector<std::string>;

/// The set as its definition states it: every generated n-gram once, in byte order.
Ngrams SetOf(const std::string& text, const NgramRule& rule) {
  Ngrams ngrams = GenerateHybridNgrams(text, rule.ngram_size, rule.kanji_ngram_size, rule.cross_boundary_ngrams);
  DeduplicateSorted(ngrams);
  return ngrams;
}

Ngrams Without(const Ngrams& ngrams, const Ngrams& others) {
  Ngrams result;
  std::set_difference(ngrams.begin(), ngrams.end(), others.begin(), others.end(), std::back_inserter(result));
  return result;
}

}  // namespace

TEST(NgramSetsTest, EachNgramIsReturnedOnceInByteOrder) {
  EXPECT_EQ(DistinctNgrams("banana", {2, 1, true}), (Ngrams{"an", "ba", "na"}));
  EXPECT_EQ(DistinctNgrams("東京a東京", {2, 1, true}), (Ngrams{"a東", "京", "東"}));
  EXPECT_EQ(DistinctNgrams("東京a東京", {2, 1, false}), (Ngrams{"京", "東"}));
  EXPECT_TRUE(DistinctNgrams("a", {2, 1, true}).empty());
  EXPECT_TRUE(DistinctNgrams("", {2, 1, true}).empty());
  EXPECT_TRUE(DistinctNgrams("abc", {0, 1, true}).empty());
}

TEST(NgramSetsTest, SizesOneToThreePack) {
  EXPECT_TRUE(PacksNgrams({1, 1, true}));
  EXPECT_TRUE(PacksNgrams({3, 3, false}));
  EXPECT_FALSE(PacksNgrams({4, 1, true}));
  EXPECT_FALSE(PacksNgrams({2, 4, true}));
  EXPECT_FALSE(PacksNgrams({0, 1, true}));
}

TEST(NgramSetsTest, OnlyNgramsMissingFromTheOtherTextAreReported) {
  // The edited word brings "ef", which the text already has at its end.
  const NgramDiff diff = DiffNgrams("ab cd ab ef", "ab ef ab ef", {2, 1, true});
  EXPECT_EQ(diff.removed, (Ngrams{" c", "cd", "d "}));
  EXPECT_EQ(diff.added, (Ngrams{"f "}));
  EXPECT_TRUE(diff.new_has_ngrams);
}

TEST(NgramSetsTest, ATextWithoutNgramsIsReportedAsSuch) {
  EXPECT_FALSE(DiffNgrams("abc", "a", {2, 1, true}).new_has_ngrams);
  EXPECT_FALSE(DiffNgrams("", "", {2, 1, true}).new_has_ngrams);
  EXPECT_TRUE(DiffNgrams("abc", "abc", {2, 1, true}).new_has_ngrams);
  EXPECT_TRUE(DiffNgrams("abcx", "abc", {2, 1, true}).new_has_ngrams);
}

/**
 * @brief Random edits give the difference of the two sets, for sizes compared as integers and as strings
 */
TEST(NgramSetsTest, TheDifferenceIsThatOfTheTwoSets) {
  // Few codepoints, so that an n-gram often occurs inside and outside the edited part.
  const std::vector<uint32_t> alphabet = {'a', 'b', ' ', 0x3042, 0x30A2, 0x6771, 0x4EAC, 0x20000, 0x10FFFF, 0};
  std::mt19937 random(1);
  const auto below = [&](size_t limit) { return static_cast<size_t>(random() % limit); };
  const auto codepoints = [&](size_t count) {
    std::vector<uint32_t> result(count);
    std::generate(result.begin(), result.end(), [&] { return alphabet[below(alphabet.size())]; });
    return result;
  };
  size_t both_ways = 0;
  for (int i = 0; i < 20000; ++i) {
    const NgramRule rule = {static_cast<int>(below(5)), static_cast<int>(below(5)), below(2) == 0};
    // Every tenth text is long and every other one of those is replaced as a whole: long lists are sorted differently.
    const bool is_long = i % 10 == 0;
    auto text = codepoints(below(is_long ? 400 : 30));
    const std::string old_text = CodepointsToUtf8(text);
    for (size_t edits = below(3); edits > 0; --edits) {
      const size_t at = below(text.size() + 1);
      const size_t removed = std::min(below(4), text.size() - at);
      const auto position = text.begin() + static_cast<std::ptrdiff_t>(at);
      text.erase(position, position + static_cast<std::ptrdiff_t>(removed));
      const auto inserted = codepoints(below(4));
      text.insert(text.begin() + static_cast<std::ptrdiff_t>(at), inserted.begin(), inserted.end());
    }
    if (i % 20 == 0) {
      text = codepoints(below(400));
    }
    const std::string new_text = CodepointsToUtf8(text);
    SCOPED_TRACE("sizes " + std::to_string(rule.ngram_size) + " and " + std::to_string(rule.kanji_ngram_size) + ", '" +
                 old_text + "' to '" + new_text + "'");

    const Ngrams old_set = SetOf(old_text, rule);
    const Ngrams new_set = SetOf(new_text, rule);
    const NgramDiff diff = DiffNgrams(old_text, new_text, rule);
    ASSERT_EQ(DistinctNgrams(old_text, rule), old_set);
    if (PacksNgrams(rule)) {
      Ngrams unpacked;
      const auto packed = PackedNgramsOf(old_text, rule);
      std::transform(packed.begin(), packed.end(), std::back_inserter(unpacked), UnpackNgram);
      ASSERT_EQ(unpacked,
                GenerateHybridNgrams(old_text, rule.ngram_size, rule.kanji_ngram_size, rule.cross_boundary_ngrams));
    }
    ASSERT_EQ(diff.removed, Without(old_set, new_set));
    ASSERT_EQ(diff.added, Without(new_set, old_set));
    ASSERT_EQ(diff.new_has_ngrams, !new_set.empty());
    both_ways += !diff.removed.empty() && !diff.added.empty() ? 1 : 0;
  }
  EXPECT_GT(both_ways, 1000U);
}

}  // namespace mygramdb::utils
