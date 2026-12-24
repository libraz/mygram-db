/**
 * @file ngram_sets.cpp
 * @brief Distinct hybrid n-grams of a text, and how they differ between two texts
 */

#include "utils/ngram_sets.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <iterator>

#include "utils/string_utils.h"

namespace mygramdb::utils {

namespace {

/// Longest n-gram that fits a PackedNgram.
constexpr int kMaxPackedSize = 3;
constexpr int kCodepointBits = 21;
constexpr uint64_t kCodepointMask = (uint64_t{1} << kCodepointBits) - 1;

/// An n-gram as left-aligned (codepoint + 1) fields; orders like its UTF-8 text.
using PackedNgram = uint64_t;

PackedNgram Pack(const uint32_t* codepoints, int size) {
  PackedNgram packed = 0;
  for (int i = 0; i < kMaxPackedSize; ++i) {
    packed = (packed << kCodepointBits) | (i < size ? uint64_t{codepoints[i]} + 1 : 0);
  }
  return packed;
}

std::string Unpack(PackedNgram packed) {
  std::array<uint32_t, kMaxPackedSize> codepoints{};
  size_t size = 0;
  for (int i = kMaxPackedSize - 1; i >= 0; --i) {
    const uint64_t field = (packed >> (i * kCodepointBits)) & kCodepointMask;
    if (field != 0) {
      codepoints[size++] = static_cast<uint32_t>(field - 1);
    }
  }
  return CodepointsToUtf8(codepoints.data(), codepoints.data() + size);
}

std::vector<std::string> Unpack(const std::vector<PackedNgram>& packed) {
  std::vector<std::string> ngrams;
  ngrams.reserve(packed.size());
  for (const PackedNgram ngram : packed) {
    ngrams.push_back(Unpack(ngram));
  }
  return ngrams;
}

bool Packs(const NgramRule& rule) {
  return std::min(rule.ngram_size, rule.kanji_ngram_size) > 0 &&
         std::max(rule.ngram_size, rule.kanji_ngram_size) <= kMaxPackedSize;
}

/// Visit the windows of @p codepoints that start in [begin, end) as visit(start, size).
template <typename Visit>
void ForEachWindow(const std::vector<uint32_t>& codepoints, size_t begin, size_t end, const NgramRule& rule,
                   Visit&& visit) {
  ForEachHybridNgram(codepoints.data(), codepoints.size(), begin, end, rule.ngram_size, rule.kanji_ngram_size,
                     rule.cross_boundary_ngrams, visit);
}

template <typename Ngram>
std::vector<Ngram> OnlyInFirst(const std::vector<Ngram>& first, const std::vector<Ngram>& second) {
  std::vector<Ngram> result;
  std::set_difference(first.begin(), first.end(), second.begin(), second.end(), std::back_inserter(result));
  return result;
}

NgramDiff DiffPacked(std::string_view old_text, std::string_view new_text, const NgramRule& rule) {
  const auto old_codepoints = Utf8ToCodepoints(old_text);
  const auto new_codepoints = Utf8ToCodepoints(new_text);
  const size_t shorter = std::min(old_codepoints.size(), new_codepoints.size());
  size_t prefix = 0;
  while (prefix < shorter && old_codepoints[prefix] == new_codepoints[prefix]) {
    ++prefix;
  }
  size_t suffix = 0;
  while (suffix < shorter - prefix &&
         old_codepoints[old_codepoints.size() - 1 - suffix] == new_codepoints[new_codepoints.size() - 1 - suffix]) {
    ++suffix;
  }

  // Only a window that touches the edited span can be in one text and not in the other.
  const size_t edited_begin = prefix - std::min<size_t>(prefix, kMaxPackedSize - 1);
  const auto edited_ngrams = [&](const std::vector<uint32_t>& codepoints) {
    std::vector<PackedNgram> packed;
    packed.reserve(codepoints.size() - suffix - edited_begin);
    ForEachWindow(codepoints, edited_begin, codepoints.size() - suffix, rule, [&](size_t start, int size) {
      if (start + static_cast<size_t>(size) > prefix) {
        packed.push_back(Pack(&codepoints[start], size));
      }
    });
    DeduplicateSorted(packed);
    return packed;
  };
  const auto old_edited = edited_ngrams(old_codepoints);
  const auto new_edited = edited_ngrams(new_codepoints);
  auto removed = OnlyInFirst(old_edited, new_edited);
  auto added = OnlyInFirst(new_edited, old_edited);

  NgramDiff diff;
  diff.new_has_ngrams = !new_edited.empty();
  if (diff.new_has_ngrams && removed.empty() && added.empty()) {
    return diff;
  }

  // An n-gram that also occurs in the common prefix or suffix is in both texts.
  std::vector<PackedNgram> common;
  const auto collect_common = [&](size_t start, int size) {
    if (start + static_cast<size_t>(size) > prefix && start < old_codepoints.size() - suffix) {
      return;
    }
    diff.new_has_ngrams = true;
    const PackedNgram packed = Pack(&old_codepoints[start], size);
    if (std::binary_search(removed.begin(), removed.end(), packed) ||
        std::binary_search(added.begin(), added.end(), packed)) {
      common.push_back(packed);
    }
  };
  ForEachWindow(old_codepoints, 0, prefix, rule, collect_common);
  ForEachWindow(old_codepoints, old_codepoints.size() - suffix, old_codepoints.size(), rule, collect_common);
  DeduplicateSorted(common);
  diff.removed = Unpack(OnlyInFirst(removed, common));
  diff.added = Unpack(OnlyInFirst(added, common));
  return diff;
}

}  // namespace

std::vector<std::string> DistinctNgrams(std::string_view text, const NgramRule& rule) {
  if (!Packs(rule)) {
    auto ngrams = GenerateHybridNgrams(text, rule.ngram_size, rule.kanji_ngram_size, rule.cross_boundary_ngrams);
    DeduplicateSorted(ngrams);
    return ngrams;
  }
  const auto codepoints = Utf8ToCodepoints(text);
  std::vector<PackedNgram> packed;
  packed.reserve(codepoints.size());
  ForEachWindow(codepoints, 0, codepoints.size(), rule,
                [&](size_t start, int size) { packed.push_back(Pack(&codepoints[start], size)); });
  DeduplicateSorted(packed);
  return Unpack(packed);
}

NgramDiff DiffNgrams(std::string_view old_text, std::string_view new_text, const NgramRule& rule) {
  if (Packs(rule)) {
    return DiffPacked(old_text, new_text, rule);
  }
  const auto old_ngrams = DistinctNgrams(old_text, rule);
  const auto new_ngrams = DistinctNgrams(new_text, rule);
  return {OnlyInFirst(old_ngrams, new_ngrams), OnlyInFirst(new_ngrams, old_ngrams), !new_ngrams.empty()};
}

}  // namespace mygramdb::utils
