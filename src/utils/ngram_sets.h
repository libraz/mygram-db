/**
 * @file ngram_sets.h
 * @brief Distinct hybrid n-grams of a text, and how they differ between two texts
 *
 * Both results are in the byte order of the n-grams. N-grams of up to three codepoints are compared as integers and
 * become strings only when they are returned; longer ones are compared as strings.
 */

#pragma once

#include <cstdint>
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

/// Up to three codepoints, each plus one, in 21 bits each from the top; the order is the byte order of the terms.
using PackedNgram = uint64_t;

/// Whether every n-gram of @p rule fits a PackedNgram.
bool PacksNgrams(const NgramRule& rule);

/// The n-grams GenerateHybridNgrams returns, repeats included, in packed form. Requires PacksNgrams(rule).
std::vector<PackedNgram> PackedNgramsOf(std::string_view text, const NgramRule& rule);

/// The text of a packed n-gram.
std::string UnpackNgram(PackedNgram packed);

/// The n-grams GenerateHybridNgrams returns, each once.
std::vector<std::string> DistinctNgrams(std::string_view text, const NgramRule& rule);

/// The differences between DistinctNgrams(old_text) and DistinctNgrams(new_text).
NgramDiff DiffNgrams(std::string_view old_text, std::string_view new_text, const NgramRule& rule);

}  // namespace mygramdb::utils
