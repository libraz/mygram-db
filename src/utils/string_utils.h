/**
 * @file string_utils.h
 * @brief String utility functions for text normalization and processing
 */

#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "utils/namespace_compat.h"

namespace mygramdb::utils {

/**
 * @brief Convert one ASCII byte to lowercase, leaving every other byte unchanged.
 */
constexpr unsigned char AsciiToLower(unsigned char character) noexcept {
  if (character >= 'A' && character <= 'Z') {
    return static_cast<unsigned char>(character + ('a' - 'A'));
  }
  return character;
}

/**
 * @brief Convert one ASCII byte to uppercase, leaving every other byte unchanged.
 */
constexpr unsigned char AsciiToUpper(unsigned char character) noexcept {
  if (character >= 'a' && character <= 'z') {
    return static_cast<unsigned char>(character - ('a' - 'A'));
  }
  return character;
}

/**
 * @brief Compare strings using ASCII-only case folding without allocating.
 *
 * Bytes outside ASCII are compared exactly.
 */
inline bool EqualsAsciiCaseInsensitive(std::string_view lhs, std::string_view rhs) noexcept {
  if (lhs.size() != rhs.size()) {
    return false;
  }
  for (size_t i = 0; i < lhs.size(); ++i) {
    if (AsciiToLower(static_cast<unsigned char>(lhs[i])) != AsciiToLower(static_cast<unsigned char>(rhs[i]))) {
      return false;
    }
  }
  return true;
}

/**
 * @brief Version of the text NormalizeText produces, recorded in dumps
 *
 * Raise it with any change to that text: an index holds normalized text, so a
 * dump written in another form has to be converted before it is searched.
 * Form 1 made katakana and Japanese punctuation halfwidth under "narrow", and split a voiced katakana in two.
 */
inline constexpr uint32_t kTextNormalizationForm = 2;

/**
 * @brief Normalize text according to configuration
 *
 * Applies NFKC normalization, width conversion, and case conversion.
 * "narrow" replaces width variants with ordinary characters: fullwidth letters
 * become ASCII, halfwidth kana become composed kana.
 * Uses ICU library if available, otherwise uses simple fallback
 *
 * @param text Input text
 * @param nfkc Apply NFKC normalization
 * @param width Width conversion: "keep", "narrow", or "wide"
 * @param lower Convert to lowercase
 * @return Normalized text
 */
std::string NormalizeText(std::string_view text, bool nfkc = true, std::string_view width = "narrow",
                          bool lower = false);

/**
 * @brief Decode one strictly valid UTF-8 character.
 * @return Bytes consumed (1-4), or -1 for an invalid/truncated sequence.
 */
int TryParseUtf8Char(const unsigned char* data, size_t available, uint32_t* out_codepoint);

/// @brief Number of text normalization failures observed in this process.
uint64_t GetTextNormalizationFailureCount();

/// @brief Reset normalization failure counter. Intended for tests.
void ResetTextNormalizationFailureCountForTesting();

#ifdef USE_ICU
/**
 * @brief Normalize text using ICU
 *
 * @param text Input text
 * @param nfkc Apply NFKC normalization
 * @param width Width conversion: "keep", "narrow", or "wide"
 * @param lower Convert to lowercase
 * @return Normalized text
 */
std::string NormalizeTextICU(std::string_view text, bool nfkc, std::string_view width, bool lower);
#endif

/**
 * @brief Generate n-grams from text
 *
 * @param text Input text (should be normalized)
 * @param n N-gram size (typically 1 for unigrams)
 * @return Vector of n-gram strings
 */
std::vector<std::string> GenerateNgrams(std::string_view text, int n = 1);

/**
 * @brief Generate hybrid n-grams with configurable sizes
 *
 * CJK Ideographs (漢字) are tokenized with kanji_ngram_size,
 * while other characters are tokenized with ascii_ngram_size.
 * This provides flexibility for different language requirements.
 *
 * @param text Input text (should be normalized)
 * @param ascii_ngram_size N-gram size for ASCII/alphanumeric characters (default: 2)
 * @param kanji_ngram_size N-gram size for CJK characters (default: 1)
 * @param cross_boundary_ngrams Generate N-grams spanning CJK/non-CJK boundaries (default: true)
 * @return Vector of n-gram strings
 */
std::vector<std::string> GenerateHybridNgrams(std::string_view text, int ascii_ngram_size = 2, int kanji_ngram_size = 1,
                                              bool cross_boundary_ngrams = true);

/**
 * @brief Check if codepoint is CJK Ideograph (Kanji only, excluding Hiragana/Katakana)
 *
 * CJK Unified Ideographs ranges: 4E00-9FFF (Main), 3400-4DBF (Extension A),
 * 20000-2A6DF (Extension B), 2A700-2B73F (Extension C), 2B740-2B81F
 * (Extension D), F900-FAFF (Compatibility Ideographs).
 *
 * Note: Hiragana (3040-309F) and Katakana (30A0-30FF) are intentionally
 * excluded; they are processed with ascii_ngram_size instead of
 * kanji_ngram_size. This is the classifier GenerateHybridNgrams itself uses
 * at index time; any query-time guard reasoning about the same term's
 * n-gram coverage must call this rather than keep its own copy of these
 * ranges, or the two can drift apart.
 */
bool IsCJKIdeograph(uint32_t codepoint);

/**
 * @brief Visit the hybrid n-gram windows that start in [begin, end)
 *
 * The window rule of GenerateHybridNgrams: the first codepoint picks the size,
 * a window past the end of the text is skipped, and without
 * cross_boundary_ngrams so is one that mixes CJK and other codepoints.
 *
 * @param codepoints Text of `count` codepoints
 * @param ascii_ngram_size Positive size of a window that starts outside CJK
 * @param kanji_ngram_size Positive size of a window that starts with CJK
 * @param visit Called as visit(size_t start, int size), in text order
 */
template <typename Visit>
void ForEachHybridNgram(const uint32_t* codepoints, size_t count, size_t begin, size_t end, int ascii_ngram_size,
                        int kanji_ngram_size, bool cross_boundary_ngrams, Visit&& visit) {
  for (size_t start = begin; start < end; ++start) {
    const bool start_is_cjk = IsCJKIdeograph(codepoints[start]);
    const int size = start_is_cjk ? kanji_ngram_size : ascii_ngram_size;
    if (start + static_cast<size_t>(size) > count) {
      continue;
    }
    bool crosses_boundary = false;
    for (int i = 1; !cross_boundary_ngrams && !crosses_boundary && i < size; ++i) {
      crosses_boundary = IsCJKIdeograph(codepoints[start + static_cast<size_t>(i)]) != start_is_cjk;
    }
    if (!crosses_boundary) {
      visit(start, size);
    }
  }
}

/**
 * @brief Convert UTF-8 string to codepoint vector
 *
 * @param text UTF-8 encoded string
 * @return Vector of Unicode codepoints
 */
std::vector<uint32_t> Utf8ToCodepoints(std::string_view text);

/**
 * @brief Convert UTF-8 string to codepoints, writing to a caller-provided buffer
 *
 * Avoids heap allocation when the buffer is large enough. If the text has more
 * codepoints than buffer_capacity, returns 0 and the caller should fall back
 * to the vector-returning overload.
 *
 * @param text UTF-8 encoded string
 * @param buffer Output buffer for codepoints
 * @param buffer_capacity Maximum number of codepoints the buffer can hold
 * @return Number of codepoints written, or SIZE_MAX if buffer was too small
 */
size_t Utf8ToCodepoints(std::string_view text, uint32_t* buffer, size_t buffer_capacity);

/**
 * @brief Convert codepoint vector to UTF-8 string
 *
 * @param codepoints Vector of Unicode codepoints
 * @return UTF-8 encoded string
 */
std::string CodepointsToUtf8(const std::vector<uint32_t>& codepoints);

/**
 * @brief Convert a range of codepoints to UTF-8 string
 *
 * Avoids heap allocation of a temporary vector when converting a sub-range.
 *
 * @param begin Iterator to first codepoint
 * @param end Iterator past last codepoint
 * @return UTF-8 encoded string
 */
std::string CodepointsToUtf8(const uint32_t* begin, const uint32_t* end);

/**
 * @brief Format bytes to human-readable string (e.g., "1.5MB", "500KB")
 *
 * @param bytes Number of bytes
 * @return Human-readable string
 */
std::string FormatBytes(size_t bytes);

/**
 * @brief Check if a string is valid UTF-8
 *
 * @param text String to validate
 * @return true if valid UTF-8, false otherwise
 */
bool IsValidUtf8(std::string_view text);

/**
 * @brief Sanitize a string by replacing invalid UTF-8 sequences with U+FFFD
 *
 * Invalid bytes are replaced with the Unicode replacement character (U+FFFD).
 * Valid UTF-8 sequences are preserved unchanged.
 *
 * @param text String to sanitize
 * @return Sanitized UTF-8 string
 */
std::string SanitizeUtf8(std::string_view text);

/**
 * @brief Trim ASCII whitespace (space, tab, CR, LF) from both ends.
 *
 * @param str Input string
 * @return Trimmed copy
 */
std::string TrimAsciiWhitespace(std::string_view str);

/**
 * @brief Trim ASCII whitespace (space, tab, CR, LF) from both ends without copying.
 *
 * @param str Input string view
 * @return View into the original string
 */
std::string_view TrimAsciiWhitespaceView(std::string_view str);

/**
 * @brief Convert a string to lowercase (ASCII only)
 *
 * @param str Input string
 * @return Lowercase copy of the string
 */
std::string ToLower(std::string_view str);

/**
 * @brief Convert a string to uppercase (ASCII only)
 *
 * @param str Input string
 * @return Uppercase copy of the string
 */
std::string ToUpper(std::string_view str);

/// Replace all occurrences of `from` with `to` in the string
std::string ReplaceAll(std::string_view str, std::string_view from, std::string_view to);

/// Split string on first occurrence of delimiter, returns {before, after}
/// If delimiter not found, returns {str, ""}
std::pair<std::string, std::string> SplitOnFirst(std::string_view str, std::string_view delimiter);

/// @brief Sort and remove duplicate elements from a vector in-place.
template <typename T>
inline void DeduplicateSorted(std::vector<T>& vec) {
  std::sort(vec.begin(), vec.end());
  vec.erase(std::unique(vec.begin(), vec.end()), vec.end());
}

/**
 * @brief Generate n-grams for a query term using the appropriate strategy
 *
 * Encapsulates the 3-branch n-gram selection logic:
 * - kanji_ngram_size > 0: Use GenerateHybridNgrams with both sizes
 * - ngram_size == 0: Use GenerateHybridNgrams with default parameters
 * - Otherwise: Use GenerateNgrams with the given ngram_size
 *
 * @param normalized Normalized text to generate n-grams from
 * @param ngram_size N-gram size for ASCII/alphanumeric characters
 * @param kanji_ngram_size N-gram size for CJK characters (0 = not configured)
 * @param cross_boundary_ngrams Generate n-grams spanning CJK/non-CJK boundaries
 * @return Vector of n-gram strings
 */
std::vector<std::string> GenerateQueryNgrams(std::string_view normalized, int ngram_size, int kanji_ngram_size,
                                             bool cross_boundary_ngrams);

/**
 * @brief Count UTF-8 code points in a string
 * @param text UTF-8 encoded text
 * @return Number of Unicode code points
 */
size_t CountCodePoints(std::string_view text);

/**
 * @brief Check if a Unicode whitespace character starts at the given position
 *
 * Detects ASCII whitespace and Unicode whitespace characters including:
 * U+0085 (Next Line), U+00A0 (No-Break Space), U+1680 (Ogham Space Mark), U+2000-U+200A,
 * U+2028 (Line Separator), U+2029 (Paragraph Separator), U+202F (Narrow No-Break Space),
 * U+205F (Medium Mathematical Space), U+3000 (Ideographic Space).
 *
 * @param text Input text
 * @param pos Position to check
 * @param[out] char_len Set to the number of bytes consumed by the whitespace character (1-3)
 * @return true if a whitespace character starts at pos
 */
bool IsUnicodeWhitespace(std::string_view text, size_t pos, size_t& char_len);

}  // namespace mygramdb::utils
