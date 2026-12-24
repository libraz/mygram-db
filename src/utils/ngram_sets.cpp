/**
 * @file ngram_sets.cpp
 * @brief Distinct hybrid n-grams of a text, and how they differ between two texts
 */

#include "utils/ngram_sets.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <iterator>
#include <limits>
#include <utility>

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

/// Shorter lists are sorted by comparison. At 64 n-grams the radix sort takes 0.45 times as long for one kanji and
/// 1.07 times for two kanji or three kana, whose keys vary in more bytes; at 48 those took 1.4 times.
constexpr size_t kMinRadixSortSize = 64;

/// DeduplicateSorted for packed n-grams: a byte-wise radix sort that skips the bytes all of them share.
void DeduplicatePacked(std::vector<PackedNgram>& packed) {
  if (packed.size() < kMinRadixSortSize) {
    DeduplicateSorted(packed);
    return;
  }
  constexpr int kDigitBits = 8;
  constexpr size_t kDigits = size_t{1} << kDigitBits;
  PackedNgram varying = 0;
  for (const PackedNgram ngram : packed) {
    varying |= ngram ^ packed.front();
  }
  std::vector<PackedNgram> sorted(packed.size());
  for (int shift = 0; shift < std::numeric_limits<PackedNgram>::digits; shift += kDigitBits) {
    const auto digit = [shift](PackedNgram ngram) { return static_cast<size_t>(ngram >> shift) & (kDigits - 1); };
    if (digit(varying) == 0) {
      continue;
    }
    std::array<size_t, kDigits> positions{};
    for (const PackedNgram ngram : packed) {
      ++positions[digit(ngram)];
    }
    size_t next = 0;
    for (size_t& position : positions) {
      next += std::exchange(position, next);
    }
    for (const PackedNgram ngram : packed) {
      sorted[positions[digit(ngram)]++] = ngram;
    }
    packed.swap(sorted);
  }
  packed.erase(std::unique(packed.begin(), packed.end()), packed.end());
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

/// Whether an n-gram of a SymmetricDifference() is only in the second set; the bit above the packed fields.
constexpr PackedNgram kOnlyInSecond = PackedNgram{1} << (kMaxPackedSize * kCodepointBits);

/// The n-grams in only one of two sorted sets, in their order.
std::vector<PackedNgram> SymmetricDifference(const std::vector<PackedNgram>& first,
                                             const std::vector<PackedNgram>& second) {
  std::vector<PackedNgram> result(first.size() + second.size());
  size_t size = 0;
  size_t i = 0;
  size_t j = 0;
  // Without branches on the comparison, whose outcome no predictor can guess.
  while (i < first.size() && j < second.size()) {
    const PackedNgram a = first[i];
    const PackedNgram b = second[j];
    result[size] = a < b ? a : b | kOnlyInSecond;
    size += static_cast<size_t>(a != b);
    i += static_cast<size_t>(a <= b);
    j += static_cast<size_t>(b <= a);
  }
  for (; i < first.size(); ++i) {
    result[size++] = first[i];
  }
  for (; j < second.size(); ++j) {
    result[size++] = second[j] | kOnlyInSecond;
  }
  result.resize(size);
  return result;
}

std::vector<std::string> OnlyInFirst(const std::vector<std::string>& first, const std::vector<std::string>& second) {
  std::vector<std::string> result;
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
    DeduplicatePacked(packed);
    return packed;
  };
  const auto old_edited = edited_ngrams(old_codepoints);
  const auto new_edited = edited_ngrams(new_codepoints);
  const auto changed = SymmetricDifference(old_edited, new_edited);

  NgramDiff diff;
  diff.new_has_ngrams = !new_edited.empty();
  if (diff.new_has_ngrams && changed.empty()) {
    return diff;
  }

  // An n-gram that also occurs in the common prefix or suffix is in both texts.
  std::vector<bool> common(changed.size(), false);
  const auto mark_common = [&](size_t start, int size) {
    if (start + static_cast<size_t>(size) > prefix && start < old_codepoints.size() - suffix) {
      return;
    }
    diff.new_has_ngrams = true;
    const PackedNgram packed = Pack(&old_codepoints[start], size);
    const auto found = std::lower_bound(changed.begin(), changed.end(), packed,
                                        [](PackedNgram a, PackedNgram b) { return (a & ~kOnlyInSecond) < b; });
    if (found != changed.end() && (*found & ~kOnlyInSecond) == packed) {
      common[static_cast<size_t>(found - changed.begin())] = true;
    }
  };
  ForEachWindow(old_codepoints, 0, prefix, rule, mark_common);
  ForEachWindow(old_codepoints, old_codepoints.size() - suffix, old_codepoints.size(), rule, mark_common);

  diff.removed.reserve(std::min(changed.size(), old_edited.size()));
  diff.added.reserve(std::min(changed.size(), new_edited.size()));
  for (size_t i = 0; i < changed.size(); ++i) {
    if (!common[i]) {
      ((changed[i] & kOnlyInSecond) != 0 ? diff.added : diff.removed).push_back(Unpack(changed[i] & ~kOnlyInSecond));
    }
  }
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
  DeduplicatePacked(packed);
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
