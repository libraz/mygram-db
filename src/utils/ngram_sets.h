/**
 * @file ngram_sets.h
 * @brief Distinct hybrid n-grams of a text, and how they differ between two texts
 *
 * Both results are in the byte order of the n-grams. N-grams of up to three codepoints are compared as integers and
 * become strings only when they are returned; longer ones are compared as strings.
 */

#pragma once

#include <string>
#include <string_view>
#include <vector>

namespace mygramdb::utils {

/// The arguments of GenerateHybridNgrams that select its windows.
struct NgramRule {
  int ngram_size = 0;
  int kanji_ngram_size = 0;
  bool cross_boundary_ngrams = true;
};

/// What replacing one text by another does to its set of n-grams.
struct NgramDiff {
  std::vector<std::string> removed;  ///< Only in the old text
  std::vector<std::string> added;    ///< Only in the new text
  bool new_has_ngrams = false;       ///< The new text has at least one n-gram
};

/// The n-grams GenerateHybridNgrams returns, each once.
std::vector<std::string> DistinctNgrams(std::string_view text, const NgramRule& rule);

/// The differences between DistinctNgrams(old_text) and DistinctNgrams(new_text).
NgramDiff DiffNgrams(std::string_view old_text, std::string_view new_text, const NgramRule& rule);

}  // namespace mygramdb::utils
