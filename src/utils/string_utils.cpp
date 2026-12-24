/**
 * @file string_utils.cpp
 * @brief Implementation of string utility functions
 */

#include "utils/string_utils.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <memory>

#include "utils/constants.h"
#include "utils/structured_log.h"

#ifdef USE_ICU
#include <unicode/brkiter.h>
#include <unicode/bytestream.h>
#include <unicode/casemap.h>
#include <unicode/locid.h>
#include <unicode/normalizer2.h>
#include <unicode/translit.h>
#include <unicode/uniset.h>
#include <unicode/unistr.h>
#endif

namespace mygramdb::utils {

namespace {

// UTF-8 byte masks and patterns
constexpr uint8_t kUtf8OneByteMask = 0x80;       // 10000000
constexpr uint8_t kUtf8TwoByteMask = 0xE0;       // 11100000
constexpr uint8_t kUtf8TwoBytePattern = 0xC0;    // 11000000
constexpr uint8_t kUtf8ThreeByteMask = 0xF0;     // 11110000
constexpr uint8_t kUtf8ThreeBytePattern = 0xE0;  // 11100000
constexpr uint8_t kUtf8FourByteMask = 0xF8;      // 11111000
constexpr uint8_t kUtf8FourBytePattern = 0xF0;   // 11110000

// UTF-8 continuation byte masks
constexpr uint8_t kUtf8ContinuationCheckMask = 0xC0;  // 11000000 (mask for verifying continuation bytes)
constexpr uint8_t kUtf8ContinuationMask = 0x3F;       // 00111111 (mask for extracting data from continuation bytes)
constexpr uint8_t kUtf8ContinuationPattern = 0x80;    // 10000000

// UTF-8 data extraction masks
constexpr uint8_t kUtf8TwoByteDatMask = 0x1F;    // 00011111
constexpr uint8_t kUtf8ThreeByteDatMask = 0x0F;  // 00001111
constexpr uint8_t kUtf8FourByteDatMask = 0x07;   // 00000111

// UTF-8 bit shift amounts
constexpr int kUtf8Shift6 = 6;
constexpr int kUtf8Shift12 = 12;
constexpr int kUtf8Shift18 = 18;

// Unicode codepoint ranges
constexpr uint32_t kUnicodeMaxOneByte = 0x7F;
constexpr uint32_t kUnicodeMaxTwoByte = 0x7FF;
constexpr uint32_t kUnicodeMaxThreeByte = 0xFFFF;
constexpr uint32_t kUnicodeMaxCodepoint = 0x10FFFF;

// UTF-16 surrogate pair range (invalid in UTF-8)
constexpr uint32_t kSurrogateStart = 0xD800;
constexpr uint32_t kSurrogateEnd = 0xDFFF;

// Minimum codepoint values for each UTF-8 encoding length (to detect overlong encoding)
constexpr uint32_t kMinThreeByteCodepoint = 0x800;
constexpr uint32_t kMinFourByteCodepoint = 0x10000;

char ToLowerAsciiChar(char character) {
  const auto byte = static_cast<unsigned char>(character);
  const auto lower_byte = AsciiToLower(byte);
  return lower_byte == byte ? character : static_cast<char>(lower_byte);
}

char ToUpperAsciiChar(char character) {
  const auto byte = static_cast<unsigned char>(character);
  const auto upper_byte = AsciiToUpper(byte);
  return upper_byte == byte ? character : static_cast<char>(upper_byte);
}

/// Number of ASCII bytes text starts with, read a machine word at a time.
size_t AsciiPrefixLength(std::string_view text) {
  constexpr uint64_t kHighBits = 0x8080808080808080ULL;
  size_t i = 0;
  for (; i + sizeof(uint64_t) <= text.size(); i += sizeof(uint64_t)) {
    uint64_t word = 0;
    std::memcpy(&word, text.data() + i, sizeof(word));
    if ((word & kHighBits) != 0) {
      break;
    }
  }
  while (i < text.size() && (static_cast<unsigned char>(text[i]) & kUtf8OneByteMask) == 0) {
    ++i;
  }
  return i;
}

std::atomic<uint64_t> g_text_normalization_failures{0};

void RecordTextNormalizationFailure(std::string_view reason, std::string_view status, size_t input_size) {
  g_text_normalization_failures.fetch_add(1, std::memory_order_relaxed);
  StructuredLog()
      .Event("text_normalization_failed")
      .Field("reason", reason)
      .Field("icu_status", status)
      .Field("input_size", input_size)
      .Warn();
}

}  // namespace

/**
 * @brief Try to parse a single UTF-8 character from a byte sequence.
 *
 * Returns the number of bytes in a valid UTF-8 sequence starting at data[0],
 * or -1 if the sequence is invalid. If valid, writes the decoded codepoint to *out_cp.
 *
 * @param data Pointer to the start of the byte sequence
 * @param available Number of bytes available from data onward
 * @param out_cp Output: decoded Unicode codepoint (only written on success)
 * @return Number of bytes consumed (1-4), or -1 on invalid sequence
 */
int TryParseUtf8Char(const unsigned char* data, size_t available, uint32_t* out_cp) {
  if (available == 0) {
    return -1;
  }
  auto first_byte = data[0];

  if ((first_byte & kUtf8OneByteMask) == 0) {
    // ASCII (0xxxxxxx)
    *out_cp = first_byte;
    return 1;
  }
  if ((first_byte & kUtf8TwoByteMask) == kUtf8TwoBytePattern) {
    // 2-byte sequence (110xxxxx 10xxxxxx)
    if (first_byte < 0xC2) {
      return -1;  // Overlong encoding
    }
    if (available < 2) {
      return -1;
    }
    auto second = data[1];
    if ((second & kUtf8ContinuationCheckMask) != kUtf8ContinuationPattern) {
      return -1;
    }
    *out_cp = ((first_byte & kUtf8TwoByteDatMask) << kUtf8Shift6) | (second & kUtf8ContinuationMask);
    return 2;
  }
  if ((first_byte & kUtf8ThreeByteMask) == kUtf8ThreeBytePattern) {
    // 3-byte sequence (1110xxxx 10xxxxxx 10xxxxxx)
    if (available < 3) {
      return -1;
    }
    auto second = data[1];
    auto third = data[2];
    if ((second & kUtf8ContinuationCheckMask) != kUtf8ContinuationPattern ||
        (third & kUtf8ContinuationCheckMask) != kUtf8ContinuationPattern) {
      return -1;
    }
    uint32_t codepoint = ((first_byte & kUtf8ThreeByteDatMask) << kUtf8Shift12) |
                         ((second & kUtf8ContinuationMask) << kUtf8Shift6) | (third & kUtf8ContinuationMask);
    if (codepoint < kMinThreeByteCodepoint || (codepoint >= kSurrogateStart && codepoint <= kSurrogateEnd)) {
      return -1;  // Overlong or surrogate
    }
    *out_cp = codepoint;
    return 3;
  }
  if ((first_byte & kUtf8FourByteMask) == kUtf8FourBytePattern) {
    // 4-byte sequence (11110xxx 10xxxxxx 10xxxxxx 10xxxxxx)
    if (first_byte > 0xF4) {
      return -1;  // Invalid start byte (F5-FF)
    }
    if (available < 4) {
      return -1;
    }
    auto second = data[1];
    auto third = data[2];
    auto fourth = data[3];
    if ((second & kUtf8ContinuationCheckMask) != kUtf8ContinuationPattern ||
        (third & kUtf8ContinuationCheckMask) != kUtf8ContinuationPattern ||
        (fourth & kUtf8ContinuationCheckMask) != kUtf8ContinuationPattern) {
      return -1;
    }
    uint32_t codepoint = ((first_byte & kUtf8FourByteDatMask) << kUtf8Shift18) |
                         ((second & kUtf8ContinuationMask) << kUtf8Shift12) |
                         ((third & kUtf8ContinuationMask) << kUtf8Shift6) | (fourth & kUtf8ContinuationMask);
    if (codepoint < kMinFourByteCodepoint || codepoint > kUnicodeMaxCodepoint) {
      return -1;  // Overlong or out of range
    }
    *out_cp = codepoint;
    return 4;
  }
  // Invalid start byte
  return -1;
}

namespace {

/**
 * @brief Check if codepoint is in UTF-16 surrogate range (invalid in UTF-8)
 */
inline bool IsSurrogateCodepoint(uint32_t codepoint) {
  return codepoint >= kSurrogateStart && codepoint <= kSurrogateEnd;
}

// CJK Ideograph ranges (Kanji)
constexpr uint32_t kCjkMainStart = 0x4E00;
constexpr uint32_t kCjkMainEnd = 0x9FFF;
constexpr uint32_t kCjkExtAStart = 0x3400;
constexpr uint32_t kCjkExtAEnd = 0x4DBF;
constexpr uint32_t kCjkExtBStart = 0x20000;
constexpr uint32_t kCjkExtBEnd = 0x2A6DF;
constexpr uint32_t kCjkExtCStart = 0x2A700;
constexpr uint32_t kCjkExtCEnd = 0x2B73F;
constexpr uint32_t kCjkExtDStart = 0x2B740;
constexpr uint32_t kCjkExtDEnd = 0x2B81F;
constexpr uint32_t kCjkCompatStart = 0xF900;
constexpr uint32_t kCjkCompatEnd = 0xFAFF;

// Byte formatting constants - use shared kBytesPerKilobyteDouble from constants.h
using mygram::constants::kBytesPerKilobyteDouble;
constexpr double kLargeUnitThreshold = 100.0;
constexpr double kMediumUnitThreshold = 10.0;

// Stack buffer size for codepoint conversion in GenerateNgrams/GenerateHybridNgrams.
// 128 codepoints covers most practical text inputs without heap allocation.
constexpr size_t kStackBufSize = 128;

}  // namespace

std::vector<uint32_t> Utf8ToCodepoints(std::string_view text) {
  std::vector<uint32_t> codepoints;
  codepoints.reserve(text.size() / 2 + 1);  // Balance between ASCII and CJK

  const auto* data = reinterpret_cast<const unsigned char*>(text.data());
  size_t i = 0;
  while (i < text.size()) {
    uint32_t codepoint = 0;
    int char_len = TryParseUtf8Char(data + i, text.size() - i, &codepoint);
    if (char_len > 0) {
      codepoints.push_back(codepoint);
      i += static_cast<size_t>(char_len);
    } else {
      // Invalid sequence, skip one byte and try again (replacement strategy)
      ++i;
    }
  }

  return codepoints;
}

size_t Utf8ToCodepoints(std::string_view text, uint32_t* buffer, size_t buffer_capacity) {
  size_t count = 0;

  const auto* data = reinterpret_cast<const unsigned char*>(text.data());
  size_t i = 0;
  while (i < text.size()) {
    uint32_t codepoint = 0;
    int char_len = TryParseUtf8Char(data + i, text.size() - i, &codepoint);
    if (char_len > 0) {
      if (count >= buffer_capacity) {
        return SIZE_MAX;  // Buffer too small, caller should fall back to vector version
      }
      buffer[count++] = codepoint;
      i += static_cast<size_t>(char_len);
    } else {
      ++i;
    }
  }

  return count;
}

std::string CodepointsToUtf8(const uint32_t* begin, const uint32_t* end) {
  std::string result;
  result.reserve(static_cast<size_t>(end - begin) * 3);  // Estimate

  for (const uint32_t* it = begin; it != end; ++it) {
    uint32_t codepoint = *it;
    // Skip invalid codepoints: surrogates and beyond Unicode max
    if (IsSurrogateCodepoint(codepoint) || codepoint > kUnicodeMaxCodepoint) {
      continue;
    }

    if (codepoint <= kUnicodeMaxOneByte) {
      result += static_cast<char>(codepoint);
    } else if (codepoint <= kUnicodeMaxTwoByte) {
      result += static_cast<char>(kUtf8TwoBytePattern | (codepoint >> kUtf8Shift6));
      result += static_cast<char>(kUtf8ContinuationPattern | (codepoint & kUtf8ContinuationMask));
    } else if (codepoint <= kUnicodeMaxThreeByte) {
      result += static_cast<char>(kUtf8ThreeBytePattern | (codepoint >> kUtf8Shift12));
      result += static_cast<char>(kUtf8ContinuationPattern | ((codepoint >> kUtf8Shift6) & kUtf8ContinuationMask));
      result += static_cast<char>(kUtf8ContinuationPattern | (codepoint & kUtf8ContinuationMask));
    } else {
      result += static_cast<char>(kUtf8FourBytePattern | (codepoint >> kUtf8Shift18));
      result += static_cast<char>(kUtf8ContinuationPattern | ((codepoint >> kUtf8Shift12) & kUtf8ContinuationMask));
      result += static_cast<char>(kUtf8ContinuationPattern | ((codepoint >> kUtf8Shift6) & kUtf8ContinuationMask));
      result += static_cast<char>(kUtf8ContinuationPattern | (codepoint & kUtf8ContinuationMask));
    }
  }

  return result;
}

std::string CodepointsToUtf8(const std::vector<uint32_t>& codepoints) {
  return CodepointsToUtf8(codepoints.data(), codepoints.data() + codepoints.size());
}

uint64_t GetTextNormalizationFailureCount() {
  return g_text_normalization_failures.load(std::memory_order_relaxed);
}

void ResetTextNormalizationFailureCountForTesting() {
  g_text_normalization_failures.store(0, std::memory_order_relaxed);
}

#ifdef USE_ICU
struct CachedTransliterator {
  explicit CachedTransliterator(const char* identifier) {
    status = U_ZERO_ERROR;
    instance.reset(icu::Transliterator::createInstance(identifier, UTRANS_FORWARD, status));
  }

  UErrorCode status = U_ZERO_ERROR;
  std::unique_ptr<icu::Transliterator> instance;
};

/**
 * @brief Replaces every width variant with the ordinary character it stands for
 *
 * Only one decomposition step is taken: full NFKC would go on to split U+FFE3
 * into a space and a combining macron. Composing afterwards turns a halfwidth
 * voiced kana, which is two characters, into its single ordinary one.
 */
class WidthFolder {
 public:
  WidthFolder()
      : variants_(icu::UnicodeString(u"[[:dt=Wide:][:dt=Narrow:]]"), status_),
        kana_(icu::UnicodeString(u"[\\u3041-\\u3096\\u3099\\u309A\\u309D\\u309E\\u30A1-\\u30FE]"), status_),
        nfkc_(icu::Normalizer2::getNFKCInstance(status_)) {
    const icu::Normalizer2* nfc = icu::Normalizer2::getNFCInstance(status_);
    if (U_SUCCESS(status_)) {
      variants_.freeze();
      kana_.freeze();
      compose_kana_ = std::make_unique<icu::FilteredNormalizer2>(*nfc, kana_);
    }
  }

  icu::UnicodeString Fold(const icu::UnicodeString& text, UErrorCode& status) const {
    if (U_FAILURE(status_)) {
      status = status_;
      return {};
    }
    if (variants_.containsNone(text)) {
      return compose_kana_->normalize(text, status);
    }
    icu::UnicodeString ordinary;
    icu::UnicodeString mapped;
    for (int32_t i = 0; i < text.length(); i = text.moveIndex32(i, 1)) {
      const UChar32 character = text.char32At(i);
      if (variants_.contains(character) && nfkc_->getRawDecomposition(character, mapped) != 0) {
        ordinary.append(mapped);
      } else {
        ordinary.append(character);
      }
    }
    return compose_kana_->normalize(ordinary, status);
  }

 private:
  UErrorCode status_ = U_ZERO_ERROR;  // initialized first: the sets below report into it
  icu::UnicodeSet variants_;
  icu::UnicodeSet kana_;
  const icu::Normalizer2* nfkc_;
  std::unique_ptr<const icu::Normalizer2> compose_kana_;
};

const WidthFolder& SharedWidthFolder() {
  static const WidthFolder folder;
  return folder;
}

CachedTransliterator& WideTransliterator() {
  thread_local CachedTransliterator transliterator("Halfwidth-Fullwidth");
  return transliterator;
}

/// NFKC and optional lowercasing without a round trip through UTF-16.
std::string NormalizeNfkcUtf8(std::string_view text, bool lower) {
  UErrorCode status = U_ZERO_ERROR;
  const icu::Normalizer2* normalizer = icu::Normalizer2::getNFKCInstance(status);
  if (U_FAILURE(status) || normalizer == nullptr) {
    RecordTextNormalizationFailure("nfkc_instance", u_errorName(status), text.size());
    return {};
  }
  std::string normalized;
  icu::StringByteSink<std::string> normalized_sink(&normalized, static_cast<int32_t>(text.size()));
  normalizer->normalizeUTF8(0, icu::StringPiece(text.data(), static_cast<int32_t>(text.size())), normalized_sink,
                            nullptr, status);
  if (U_FAILURE(status)) {
    RecordTextNormalizationFailure("nfkc_normalize", u_errorName(status), text.size());
    return {};
  }
  if (!lower) {
    return normalized;
  }
  std::string lowered;
  icu::StringByteSink<std::string> lowered_sink(&lowered, static_cast<int32_t>(normalized.size()));
  icu::CaseMap::utf8ToLower("", 0, normalized, lowered_sink, nullptr, status);
  if (U_FAILURE(status)) {
    RecordTextNormalizationFailure("lowercase", u_errorName(status), text.size());
    return {};
  }
  return lowered;
}

std::string NormalizeTextICU(std::string_view text, bool nfkc, std::string_view width, bool lower) {
  UErrorCode status = U_ZERO_ERROR;

  // NFKC leaves no width variant and no uncomposed kana, so "narrow" has nothing left to do
  // after it and the text can stay in UTF-8.
  if (nfkc && width != "wide") {
    return NormalizeNfkcUtf8(text, lower);
  }

  // Convert UTF-8 to UnicodeString
  icu::UnicodeString ustr =
      icu::UnicodeString::fromUTF8(icu::StringPiece(text.data(), static_cast<int32_t>(text.size())));

  // NFKC normalization
  if (nfkc) {
    status = U_ZERO_ERROR;
    const icu::Normalizer2* normalizer = icu::Normalizer2::getNFKCInstance(status);
    if (U_FAILURE(status) || normalizer == nullptr) {
      RecordTextNormalizationFailure("nfkc_instance", u_errorName(status), text.size());
      return {};
    }

    icu::UnicodeString normalized;
    status = U_ZERO_ERROR;
    normalizer->normalize(ustr, normalized, status);
    if (U_FAILURE(status)) {
      RecordTextNormalizationFailure("nfkc_normalize", u_errorName(status), text.size());
      return {};
    }
    ustr = normalized;
  }

  // Width conversion
  if (width == "narrow") {
    status = U_ZERO_ERROR;
    ustr = SharedWidthFolder().Fold(ustr, status);
    if (U_FAILURE(status)) {
      RecordTextNormalizationFailure("width_narrow", u_errorName(status), text.size());
      return {};
    }
  } else if (width == "wide") {
    auto& transliterator = WideTransliterator();
    if (U_FAILURE(transliterator.status) || transliterator.instance == nullptr) {
      RecordTextNormalizationFailure("width_wide", u_errorName(transliterator.status), text.size());
      return {};
    }
    transliterator.instance->transliterate(ustr);
  }

  // Lowercase conversion
  if (lower) {
    ustr.toLower(icu::Locale::getRoot());
  }

  // Convert back to UTF-8
  std::string result;
  ustr.toUTF8String(result);
  return result;
}
#endif

std::string NormalizeText(std::string_view text, [[maybe_unused]] bool nfkc, std::string_view width, bool lower) {
  // Normalization and "narrow" leave ASCII alone; only "wide" maps it to other characters.
  if (width != "wide" && AsciiPrefixLength(text) == text.size()) {
    return lower ? ToLower(text) : std::string(text);
  }
  if (!IsValidUtf8(text)) {
    RecordTextNormalizationFailure("invalid_utf8", "U_INVALID_CHAR_FOUND", text.size());
    return {};
  }

#ifdef USE_ICU
  return NormalizeTextICU(text, nfkc, width, lower);
#else
  // Fallback implementation: simple ASCII lowercasing only
  std::string result(text);

  if (lower) {
    std::transform(result.begin(), result.end(), result.begin(), ToLowerAsciiChar);
  }

  return result;
#endif
}

std::vector<std::string> GenerateNgrams(std::string_view text, int n) {
  std::vector<std::string> ngrams;

  // Convert to codepoints for proper character-level n-grams
  // Use stack buffer for short strings to avoid heap allocation
  std::array<uint32_t, kStackBufSize> stack_buf{};
  size_t cp_count = Utf8ToCodepoints(text, stack_buf.data(), kStackBufSize);
  const uint32_t* cp_data = stack_buf.data();

  // Fall back to heap for long strings
  std::vector<uint32_t> heap_buf;
  if (cp_count == SIZE_MAX) {
    heap_buf = Utf8ToCodepoints(text);
    cp_count = heap_buf.size();
    cp_data = heap_buf.data();
  }

  if (cp_count == 0 || n <= 0) {
    return ngrams;
  }

  // For n=1 (unigrams), just return each character
  if (n == 1) {
    ngrams.reserve(cp_count);
    for (size_t i = 0; i < cp_count; ++i) {
      ngrams.push_back(CodepointsToUtf8(cp_data + i, cp_data + i + 1));
    }
    return ngrams;
  }

  // For n > 1
  if (cp_count < static_cast<size_t>(n)) {
    return ngrams;
  }

  ngrams.reserve(cp_count - n + 1);
  for (size_t i = 0; i <= cp_count - n; ++i) {
    ngrams.push_back(CodepointsToUtf8(cp_data + i, cp_data + i + n));
  }

  return ngrams;
}

bool IsCJKIdeograph(uint32_t codepoint) {
  return (codepoint >= kCjkMainStart && codepoint <= kCjkMainEnd) ||    // Main block
         (codepoint >= kCjkExtAStart && codepoint <= kCjkExtAEnd) ||    // Extension A
         (codepoint >= kCjkExtBStart && codepoint <= kCjkExtBEnd) ||    // Extension B
         (codepoint >= kCjkExtCStart && codepoint <= kCjkExtCEnd) ||    // Extension C
         (codepoint >= kCjkExtDStart && codepoint <= kCjkExtDEnd) ||    // Extension D
         (codepoint >= kCjkCompatStart && codepoint <= kCjkCompatEnd);  // Compatibility
}

std::vector<std::string> GenerateHybridNgrams(std::string_view text, int ascii_ngram_size, int kanji_ngram_size,
                                              bool cross_boundary_ngrams) {
  std::vector<std::string> ngrams;

  if (ascii_ngram_size <= 0 || kanji_ngram_size <= 0) {
    return ngrams;
  }

  // Convert to codepoints for proper character-level processing
  // Use stack buffer for short strings to avoid heap allocation
  std::array<uint32_t, kStackBufSize> stack_buf{};
  size_t cp_count = Utf8ToCodepoints(text, stack_buf.data(), kStackBufSize);
  const uint32_t* cp_data = stack_buf.data();

  // Fall back to heap for long strings
  std::vector<uint32_t> heap_buf;
  if (cp_count == SIZE_MAX) {
    heap_buf = Utf8ToCodepoints(text);
    cp_count = heap_buf.size();
    cp_data = heap_buf.data();
  }

  if (cp_count == 0) {
    return ngrams;
  }

  ngrams.reserve(cp_count);  // Estimate

  ForEachHybridNgram(
      cp_data, cp_count, 0, cp_count, ascii_ngram_size, kanji_ngram_size, cross_boundary_ngrams,
      [&](size_t start, int size) { ngrams.push_back(CodepointsToUtf8(cp_data + start, cp_data + start + size)); });

  return ngrams;
}

std::string FormatBytes(size_t bytes) {
  constexpr std::array<const char*, 5> kUnits = {"B", "KB", "MB", "GB", "TB"};

  if (bytes == 0) {
    return "0B";
  }

  size_t unit_index = 0;
  auto size = static_cast<double>(bytes);

  while (size >= kBytesPerKilobyteDouble && unit_index < kUnits.size() - 1) {
    size /= kBytesPerKilobyteDouble;
    unit_index++;
  }

  // Format with snprintf for efficiency (avoids ostringstream allocation)
  char buf[32];
  // NOLINTBEGIN(cppcoreguidelines-pro-bounds-constant-array-index)
  if (size >= kLargeUnitThreshold) {
    snprintf(buf, sizeof(buf), "%.0f%s", size, kUnits[unit_index]);
  } else if (size >= kMediumUnitThreshold) {
    snprintf(buf, sizeof(buf), "%.1f%s", size, kUnits[unit_index]);
  } else {
    snprintf(buf, sizeof(buf), "%.2f%s", size, kUnits[unit_index]);
  }
  // NOLINTEND(cppcoreguidelines-pro-bounds-constant-array-index)

  return buf;
}

// NOLINTBEGIN(readability-identifier-length)
// Suppressing warnings: Short variable name 'i' is idiomatic for byte-level iteration.
bool IsValidUtf8(std::string_view text) {
  const auto* data = reinterpret_cast<const unsigned char*>(text.data());
  size_t i = 0;
  while (i < text.size()) {
    if ((data[i] & kUtf8OneByteMask) == 0) {
      i += AsciiPrefixLength(text.substr(i));
      continue;
    }
    // Kana and kanji: every lead byte in E1-EC takes any two continuation bytes.
    if (data[i] >= 0xE1 && data[i] <= 0xEC && text.size() - i >= 3 &&
        ((data[i + 1] & data[i + 2]) & kUtf8OneByteMask) != 0 && ((data[i + 1] | data[i + 2]) & 0x40) == 0) {
      i += 3;
      continue;
    }
    uint32_t codepoint = 0;
    int char_len = TryParseUtf8Char(data + i, text.size() - i, &codepoint);
    if (char_len < 0) {
      return false;
    }
    i += static_cast<size_t>(char_len);
  }
  return true;
}
// NOLINTEND(readability-identifier-length)

// NOLINTBEGIN(readability-identifier-length)
// NOLINTBEGIN(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays,cppcoreguidelines-pro-bounds-array-to-pointer-decay)
// Suppressing warnings: Short variable name 'i' is idiomatic for byte-level iteration.
// C-style array for kReplacementChar is used for efficient string appending.
std::string SanitizeUtf8(std::string_view text) {
  // U+FFFD replacement character in UTF-8
  constexpr char kReplacementChar[] = "\xEF\xBF\xBD";

  std::string result;
  result.reserve(text.size());

  const auto* data = reinterpret_cast<const unsigned char*>(text.data());
  size_t i = 0;
  while (i < text.size()) {
    uint32_t codepoint = 0;
    int char_len = TryParseUtf8Char(data + i, text.size() - i, &codepoint);
    if (char_len < 0) {
      // Invalid byte - replace with U+FFFD and skip one byte
      result += kReplacementChar;
      ++i;
    } else {
      // Valid sequence - append original bytes
      result.append(text.data() + i, static_cast<size_t>(char_len));
      i += static_cast<size_t>(char_len);
    }
  }

  return result;
}
// NOLINTEND(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays,cppcoreguidelines-pro-bounds-array-to-pointer-decay)
// NOLINTEND(readability-identifier-length)

std::string_view TrimAsciiWhitespaceView(std::string_view str) {
  constexpr std::string_view kAsciiWhitespace = " \t\r\n";
  const size_t start = str.find_first_not_of(kAsciiWhitespace);
  if (start == std::string_view::npos) {
    return {};
  }
  const size_t end = str.find_last_not_of(kAsciiWhitespace);
  return str.substr(start, end - start + 1);
}

std::string TrimAsciiWhitespace(std::string_view str) {
  return std::string(TrimAsciiWhitespaceView(str));
}

std::string ToLower(std::string_view str) {
  std::string result(str);
  std::transform(result.begin(), result.end(), result.begin(), ToLowerAsciiChar);
  return result;
}

std::string ToUpper(std::string_view str) {
  std::string result(str);
  std::transform(result.begin(), result.end(), result.begin(), ToUpperAsciiChar);
  return result;
}

std::string ReplaceAll(std::string_view str, std::string_view from, std::string_view to) {
  std::string result(str);
  if (from.empty()) {
    return result;
  }
  size_t pos = 0;
  while ((pos = result.find(from, pos)) != std::string::npos) {
    result.replace(pos, from.size(), to);
    pos += to.size();
  }
  return result;
}

std::pair<std::string, std::string> SplitOnFirst(std::string_view str, std::string_view delimiter) {
  auto pos = str.find(delimiter);
  if (pos == std::string_view::npos) {
    return {std::string(str), ""};
  }
  return {std::string(str.substr(0, pos)), std::string(str.substr(pos + delimiter.size()))};
}

std::vector<std::string> GenerateQueryNgrams(std::string_view normalized, int ngram_size, int kanji_ngram_size,
                                             bool cross_boundary_ngrams) {
  if (kanji_ngram_size > 0) {
    // When kanji_ngram_size is explicitly set but ngram_size is 0 (meaning
    // "use default"), substitute the default ASCII n-gram size (2, matching
    // GenerateHybridNgrams default parameter) to avoid returning empty results
    // due to its ascii_ngram_size <= 0 guard.
    int effective_ngram_size = (ngram_size > 0) ? ngram_size : 2;
    return GenerateHybridNgrams(normalized, effective_ngram_size, kanji_ngram_size, cross_boundary_ngrams);
  }
  if (ngram_size == 0) {
    return GenerateHybridNgrams(normalized);
  }
  return GenerateNgrams(normalized, ngram_size);
}

size_t CountCodePoints(std::string_view text) {
  size_t count = 0;
  const auto* data = reinterpret_cast<const unsigned char*>(text.data());
  for (size_t i = 0; i < text.size();) {
    uint32_t codepoint = 0;
    const int char_length = TryParseUtf8Char(data + i, text.size() - i, &codepoint);
    if (char_length < 0) {
      ++i;
      continue;
    }
    i += static_cast<size_t>(char_length);
    ++count;
  }
  return count;
}

// NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
bool IsUnicodeWhitespace(std::string_view text, size_t pos, size_t& char_len) {
  if (pos >= text.size()) {
    return false;
  }
  auto byte = static_cast<unsigned char>(text[pos]);

  // ASCII whitespace (space, tab, newline, etc.)
  if ((byte >= 0x09 && byte <= 0x0D) || byte == 0x20) {
    char_len = 1;
    return true;
  }

  // Unicode White_Space includes U+0085 (NEL) and U+00A0 (NBSP).
  if (byte == 0xC2 && pos + 1 < text.size()) {
    const auto byte2 = static_cast<unsigned char>(text[pos + 1]);
    if (byte2 == 0x85 || byte2 == 0xA0) {
      char_len = 2;
      return true;
    }
  }

  // 3-byte sequences
  if (pos + 2 < text.size()) {
    auto byte2 = static_cast<unsigned char>(text[pos + 1]);
    auto byte3 = static_cast<unsigned char>(text[pos + 2]);

    // U+1680 (Ogham Space Mark): 0xE1 0x9A 0x80
    if (byte == 0xE1 && byte2 == 0x9A && byte3 == 0x80) {
      char_len = 3;
      return true;
    }

    if (byte == 0xE2) {
      // U+2000-U+200A: 0xE2 0x80 0x80-0x8A. U+200B is not whitespace.
      if (byte2 == 0x80 && byte3 >= 0x80 && byte3 <= 0x8A) {
        char_len = 3;
        return true;
      }
      // U+2028 (Line Separator): 0xE2 0x80 0xA8
      // U+2029 (Paragraph Separator): 0xE2 0x80 0xA9
      if (byte2 == 0x80 && (byte3 == 0xA8 || byte3 == 0xA9)) {
        char_len = 3;
        return true;
      }
      // U+202F (Narrow No-Break Space): 0xE2 0x80 0xAF
      if (byte2 == 0x80 && byte3 == 0xAF) {
        char_len = 3;
        return true;
      }
      // U+205F (Medium Mathematical Space): 0xE2 0x81 0x9F
      if (byte2 == 0x81 && byte3 == 0x9F) {
        char_len = 3;
        return true;
      }
    }

    // U+3000 (Ideographic Space): 0xE3 0x80 0x80
    if (byte == 0xE3 && byte2 == 0x80 && byte3 == 0x80) {
      char_len = 3;
      return true;
    }
  }

  return false;
}
// NOLINTEND(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)

}  // namespace mygramdb::utils
