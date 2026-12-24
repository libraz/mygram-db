/**
 * @file edit_distance.cpp
 * @brief Levenshtein edit distance implementation for fuzzy search
 */

#include "utils/edit_distance.h"

#include <algorithm>
#include <cstdlib>
#include <numeric>
#include <string>
#include <vector>

#include "utils/string_utils.h"

namespace mygramdb::utils {

namespace {

/// @brief Offset of the first whitespace character at or after pos, or the text size; char_len gets its length
size_t FindWhitespace(std::string_view text, size_t pos, size_t& char_len) {
  for (; pos < text.size(); ++pos) {
    const auto byte = static_cast<unsigned char>(text[pos]);
    const bool other_printable_ascii = byte > ' ' && byte < 0x7F;
    if (!other_printable_ascii && mygram::utils::IsUnicodeWhitespace(text, pos, char_len)) {
      return pos;
    }
  }
  char_len = 0;
  return text.size();
}

/// @brief Stack DP array size limit (avoids heap allocation for short strings)
constexpr size_t kStackDpLimit = 256;

/// @brief Check if all bytes in a string are ASCII (< 0x80)
bool IsAscii(std::string_view s) {
  for (unsigned char c : s) {
    if (c >= 0x80) {
      return false;
    }
  }
  return true;
}

/// @brief Compute Levenshtein distance over raw element sequences
/// @tparam CharT Element type (uint32_t for codepoints, unsigned char for
/// ASCII)
/// @param a_data Pointer to first sequence
/// @param a_len Length of first sequence
/// @param b_data Pointer to second sequence
/// @param b_len Length of second sequence
/// @param max_distance Early termination threshold
/// @return Edit distance, or max_distance+1 if exceeded
template <typename CharT>
uint32_t ComputeDistanceImpl(const CharT* a_data, uint32_t a_len, const CharT* b_data, uint32_t b_len,
                             uint32_t max_distance) {
  // Ensure a is the shorter string for O(min(m,n)) space
  if (a_len > b_len) {
    std::swap(a_data, b_data);
    std::swap(a_len, b_len);
  }

  // Length difference alone exceeds max_distance
  if (b_len - a_len > max_distance) {
    return max_distance + 1;
  }

  // Handle empty strings
  if (a_len == 0) {
    return b_len;
  }

  // 1D DP array: use stack allocation for short strings, heap for long ones
  uint32_t dp_stack[kStackDpLimit];  // NOLINT(modernize-avoid-c-arrays)
  std::vector<uint32_t> dp_heap;
  uint32_t* dp = nullptr;
  if (a_len + 1 <= kStackDpLimit) {
    dp = dp_stack;
  } else {
    dp_heap.resize(a_len + 1);
    dp = dp_heap.data();
  }
  std::iota(dp, dp + a_len + 1, static_cast<uint32_t>(0));

  for (uint32_t i = 0; i < b_len; ++i) {
    uint32_t prev = dp[0];
    dp[0] = i + 1;
    uint32_t row_min = dp[0];

    for (uint32_t j = 0; j < a_len; ++j) {
      uint32_t cost = (a_data[j] == b_data[i]) ? 0 : 1;
      uint32_t insert_cost = dp[j + 1] + 1;
      uint32_t delete_cost = dp[j] + 1;
      uint32_t replace_cost = prev + cost;

      prev = dp[j + 1];
      dp[j + 1] = std::min({insert_cost, delete_cost, replace_cost});
      row_min = std::min(row_min, dp[j + 1]);
    }

    // Early termination: if minimum value in this row exceeds max_distance,
    // no future computation can bring it back below max_distance
    if (row_min > max_distance) {
      return max_distance + 1;
    }
  }

  return dp[a_len] <= max_distance ? dp[a_len] : max_distance + 1;
}

/// @brief Check whether any part of a continuous Unicode word is within max_distance of the term
///
/// CJK text commonly has no whitespace between words. Comparing the whole
/// whitespace-delimited segment would therefore reject a valid fuzzy match in
/// a sentence such as "私は東京都に住む". One pass keeps, for every prefix of
/// the term, the distance to the closest part of the word ending here.
bool ContainsFuzzyPart(const uint32_t* word_data, uint32_t word_len, const uint32_t* term_data, uint32_t term_len,
                       uint32_t max_distance) {
  if (term_len <= max_distance) {
    return word_len > 0;
  }
  std::vector<uint32_t> dp(term_len + 1);
  std::iota(dp.begin(), dp.end(), static_cast<uint32_t>(0));
  // Prefixes longer than this are further than max_distance away and need no exact value.
  uint32_t last_close = max_distance;
  for (uint32_t i = 0; i < word_len; ++i) {
    uint32_t diagonal = 0;
    uint32_t shorter = 0;
    uint32_t close = 0;
    const uint32_t reach = std::min(last_close + 1, term_len);
    for (uint32_t j = 1; j <= reach; ++j) {
      const uint32_t above = dp[j];
      const uint32_t value =
          std::min({diagonal + (term_data[j - 1] == word_data[i] ? 0U : 1U), above + 1, shorter + 1});
      diagonal = above;
      shorter = value;
      dp[j] = value;
      if (value <= max_distance) {
        close = j;
      }
    }
    if (close == term_len) {
      return true;
    }
    last_close = close;
    dp[close + 1] = max_distance + 1;
  }
  return false;
}

}  // namespace

uint32_t LevenshteinDistance(std::string_view a, std::string_view b, uint32_t max_distance) {
  // Fast path for identical strings
  if (a == b) {
    return 0;
  }

  // Fast path for empty strings
  if (a.empty()) {
    uint32_t b_len = IsAscii(b) ? static_cast<uint32_t>(b.size()) : CountCodePoints(b);
    return b_len <= max_distance ? b_len : max_distance + 1;
  }
  if (b.empty()) {
    uint32_t a_len = IsAscii(a) ? static_cast<uint32_t>(a.size()) : CountCodePoints(a);
    return a_len <= max_distance ? a_len : max_distance + 1;
  }

  // Optimization: for pure-ASCII strings, operate directly on bytes
  // to avoid Utf8ToCodepoints allocation
  if (IsAscii(a) && IsAscii(b)) {
    const auto* a_bytes = reinterpret_cast<const unsigned char*>(a.data());
    const auto* b_bytes = reinterpret_cast<const unsigned char*>(b.data());
    return ComputeDistanceImpl(a_bytes, static_cast<uint32_t>(a.size()), b_bytes, static_cast<uint32_t>(b.size()),
                               max_distance);
  }

  // General Unicode path
  std::vector<uint32_t> a_cp = Utf8ToCodepoints(a);
  std::vector<uint32_t> b_cp = Utf8ToCodepoints(b);
  return ComputeDistanceImpl(a_cp.data(), static_cast<uint32_t>(a_cp.size()), b_cp.data(),
                             static_cast<uint32_t>(b_cp.size()), max_distance);
}

bool ContainsFuzzyMatch(std::string_view text, std::string_view term, uint32_t max_distance) {
  if (term.empty()) {
    return true;
  }
  if (text.empty()) {
    return false;
  }

  // Pre-decode term once to avoid repeated UTF-8 scanning. The uint32_t form
  // is also used when a non-ASCII word is compared with an ASCII term.
  bool term_is_ascii = IsAscii(term);
  std::vector<uint32_t> term_codepoints =
      term_is_ascii ? std::vector<uint32_t>(term.begin(), term.end()) : Utf8ToCodepoints(term);
  uint32_t term_len =
      term_is_ascii ? static_cast<uint32_t>(term.size()) : static_cast<uint32_t>(term_codepoints.size());

  // Iterate through whitespace-delimited words in text
  size_t next = 0;
  for (size_t pos = 0; pos < text.size(); pos = next) {
    size_t whitespace_len = 0;
    const size_t word_end = FindWhitespace(text, pos, whitespace_len);
    next = word_end + whitespace_len;
    if (word_end == pos) {
      continue;
    }
    std::string_view word = text.substr(pos, word_end - pos);

    // Decode word and compute distance directly, avoiding redundant UTF-8 scans
    bool word_is_ascii = IsAscii(word);

    if (term_is_ascii && word_is_ascii) {
      // Both ASCII: operate directly on bytes, no allocation
      uint32_t word_len = static_cast<uint32_t>(word.size());
      uint32_t len_diff = (word_len > term_len) ? (word_len - term_len) : (term_len - word_len);
      if (len_diff <= max_distance) {
        const auto* w_bytes = reinterpret_cast<const unsigned char*>(word.data());
        const auto* t_bytes = reinterpret_cast<const unsigned char*>(term.data());
        uint32_t distance = ComputeDistanceImpl(w_bytes, word_len, t_bytes, term_len, max_distance);
        if (distance <= max_distance) {
          return true;
        }
      }
    } else {
      // At least one is non-ASCII: decode word to codepoints
      std::vector<uint32_t> word_codepoints;
      const uint32_t* word_data = nullptr;
      uint32_t word_len = 0;

      if (word_is_ascii) {
        // Word is ASCII but term is not; still need uint32_t for
        // ComputeDistance
        word_codepoints.assign(word.begin(), word.end());
      } else {
        word_codepoints = Utf8ToCodepoints(word);
      }
      word_data = word_codepoints.data();
      word_len = static_cast<uint32_t>(word_codepoints.size());

      if (!word_is_ascii) {
        if (ContainsFuzzyPart(word_data, word_len, term_codepoints.data(), term_len, max_distance)) {
          return true;
        }
      } else {
        uint32_t len_diff = (word_len > term_len) ? (word_len - term_len) : (term_len - word_len);
        if (len_diff <= max_distance &&
            ComputeDistanceImpl(word_data, word_len, term_codepoints.data(), term_len, max_distance) <= max_distance) {
          return true;
        }
      }
    }
  }

  return false;
}

}  // namespace mygramdb::utils
