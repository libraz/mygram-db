/**
 * @file index_serialization_test.cpp
 * @brief Tests for Index::LoadFromStream validation
 *
 * Tests that malformed index data is rejected with proper error codes
 * instead of causing excessive memory allocation or crashes.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#ifndef _WIN32
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <csignal>
#endif

#include "index/index.h"
#include "utils/crc32.h"
#include "utils/endian_utils.h"
#include "utils/error.h"

using namespace mygramdb::index;
using mygram::utils::ErrorCode;

namespace {

std::vector<std::filesystem::path> FindTemporaryArtifacts(const std::filesystem::path& final_path) {
  std::vector<std::filesystem::path> artifacts;
  const auto directory = final_path.parent_path().empty() ? std::filesystem::path(".") : final_path.parent_path();
  const std::string prefix = final_path.filename().string() + ".tmp";
  std::error_code error;
  std::filesystem::directory_iterator current(directory, error);
  const std::filesystem::directory_iterator end;
  for (; !error && current != end; current.increment(error)) {
    const std::string filename = current->path().filename().string();
    if (filename.compare(0, prefix.size(), prefix) == 0) {
      artifacts.push_back(current->path());
    }
  }
  return artifacts;
}

/**
 * @brief Helper to build a raw V1 index stream with configurable term_len
 *
 * V1 format: [magic "MGIX"][version=1][ngram_size][term_count][term entries...]
 * Each term entry: [term_len][term_bytes][posting_size][posting_data]
 */
std::string BuildV1IndexWithTermLen(uint32_t term_len) {
  std::vector<uint8_t> data;

  auto append = [&](const void* ptr, size_t size) {
    const auto* bytes = static_cast<const uint8_t*>(ptr);
    data.insert(data.end(), bytes, bytes + size);
  };

  // Magic "MGIX"
  data.push_back('M');
  data.push_back('G');
  data.push_back('I');
  data.push_back('X');

  // Version = 1 (V1, no CRC32)
  uint32_t version = mygram::utils::ToLittleEndian(static_cast<uint32_t>(1));
  append(&version, sizeof(version));

  // ngram_size = 2
  uint32_t ngram = mygram::utils::ToLittleEndian(static_cast<uint32_t>(2));
  append(&ngram, sizeof(ngram));

  // term_count = 1
  uint64_t term_count = mygram::utils::ToLittleEndian(static_cast<uint64_t>(1));
  append(&term_count, sizeof(term_count));

  // term_len (the value under test)
  uint32_t tl = mygram::utils::ToLittleEndian(term_len);
  append(&tl, sizeof(tl));

  // Pad with enough zeros to prevent "truncated data" from triggering before
  // the term_len validation. We need term_len bytes for the term string,
  // plus 8 bytes for posting_size, plus some posting data.
  size_t padding = static_cast<size_t>(term_len) + 128;
  // Cap padding to avoid allocating too much memory in the test
  if (padding > 200000) {
    padding = 200000;
  }
  data.resize(data.size() + padding, 0);

  return std::string(data.begin(), data.end());
}

/**
 * @brief Build a raw MGIX payload of a legacy format version carrying no terms
 *
 * Only the newest version is ever written by SaveToStream, so the fields an
 * older version does and does not carry can be exercised only from a payload
 * built by hand. V1 carries ngram_size alone, V2 adds the CRC32 trailer, V3
 * adds kanji_ngram_size and cross_boundary_ngrams.
 */
std::string BuildLegacyIndexHeader(uint32_t version, uint32_t ngram_size, uint32_t kanji_ngram_size = 1,
                                   bool cross_boundary = true) {
  std::string data;

  auto append = [&](const void* ptr, size_t size) {
    const auto* bytes = static_cast<const char*>(ptr);
    data.append(bytes, size);
  };

  data.append("MGIX");

  uint32_t version_le = mygram::utils::ToLittleEndian(version);
  append(&version_le, sizeof(version_le));

  uint32_t ngram_le = mygram::utils::ToLittleEndian(ngram_size);
  append(&ngram_le, sizeof(ngram_le));

  if (version >= 3) {
    uint32_t kanji_le = mygram::utils::ToLittleEndian(kanji_ngram_size);
    append(&kanji_le, sizeof(kanji_le));
    uint8_t cross = cross_boundary ? 1 : 0;
    append(&cross, sizeof(cross));
  }

  uint64_t term_count = mygram::utils::ToLittleEndian(static_cast<uint64_t>(0));
  append(&term_count, sizeof(term_count));

  if (version >= 2) {
    uint32_t crc = mygram::utils::ToLittleEndian(mygram::utils::ComputeCRC32(data.data(), data.size()));
    append(&crc, sizeof(crc));
  }

  return data;
}

/**
 * @brief Build a raw V1 MGIX payload from (term, posting blob) entries
 *
 * V1 carries no CRC32, so a structurally inconsistent payload reaches the term decoder.
 */
std::string BuildV1Index(const std::vector<std::pair<std::string, std::vector<uint8_t>>>& entries) {
  std::string data = "MGIX";
  auto append_le = [&](auto value) {
    auto le = mygram::utils::ToLittleEndian(value);
    data.append(reinterpret_cast<const char*>(&le), sizeof(le));
  };
  append_le(static_cast<uint32_t>(1));  // version
  append_le(static_cast<uint32_t>(2));  // ngram_size
  append_le(static_cast<uint64_t>(entries.size()));
  for (const auto& [term, posting] : entries) {
    append_le(static_cast<uint32_t>(term.size()));
    data.append(term);
    append_le(static_cast<uint64_t>(posting.size()));
    data.append(posting.begin(), posting.end());
  }
  return data;
}

/// Fixed-width delta posting blob holding the single document @p doc_id.
std::vector<uint8_t> SingleDocPosting(uint32_t doc_id) {
  std::vector<uint8_t> blob = {0x00, 0x01, 0x00, 0x00, 0x00};
  for (int shift = 0; shift < 32; shift += 8) {
    blob.push_back(static_cast<uint8_t>(doc_id >> shift));
  }
  return blob;
}

}  // namespace

TEST(IndexSerializationTest, LoadFromStreamRejectsDuplicateTermsAndTrailingPostingBytes) {
  {
    Index index(2);
    std::istringstream valid(BuildV1Index({{"ab", SingleDocPosting(5)}, {"bc", SingleDocPosting(5)}}));
    ASSERT_TRUE(index.LoadFromStream(valid).has_value());
    EXPECT_EQ(index.TermCount(), 2U);
  }
  {
    Index index(2);
    index.AddDocument(1, "zz");
    std::istringstream duplicate(BuildV1Index({{"ab", SingleDocPosting(5)}, {"ab", SingleDocPosting(6)}}));
    auto result = index.LoadFromStream(duplicate);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::kStorageCorrupted);
    EXPECT_NE(result.error().message().find("Duplicate term"), std::string::npos) << result.error().message();
    EXPECT_EQ(index.TermCount(), 1U) << "a refused load leaves the live index untouched";
  }
  {
    Index index(2);
    auto padded = SingleDocPosting(5);
    padded.insert(padded.end(), {0xDE, 0xAD, 0xBE});
    std::istringstream trailing(BuildV1Index({{"ab", padded}}));
    auto result = index.LoadFromStream(trailing);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::kStorageCorrupted);
    EXPECT_NE(result.error().message().find("trailing bytes"), std::string::npos) << result.error().message();
  }
}

/**
 * @brief LoadFromStream rejects excessively large term_len
 *
 * A malformed index file with term_len > 10000 should return kStorageCorrupted
 * instead of attempting a multi-GB allocation.
 */
TEST(IndexSerializationTest, LoadFromStreamRejectsExcessiveTermLength) {
  // Build a V1 index stream with term_len=100000 (> kMaxTermLength=10000)
  std::string data = BuildV1IndexWithTermLen(100000);
  std::istringstream iss(data);

  Index index(2);
  auto result = index.LoadFromStream(iss);
  EXPECT_FALSE(result.has_value());
  // Should fail with kStorageCorrupted, not crash with OOM
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageCorrupted);
}

/**
 * @brief Verify LoadFromStream accepts a valid term_len within bounds
 */
TEST(IndexSerializationTest, LoadFromStreamAcceptsValidTermLength) {
  // Build a V1 index stream with term_len=5 (well within limits)
  // This will still fail because the posting data is all zeros,
  // but it should NOT fail due to term_len validation.
  std::string data = BuildV1IndexWithTermLen(5);
  std::istringstream iss(data);

  Index index(2);
  auto result = index.LoadFromStream(iss);

  // The result may succeed or fail for other reasons (invalid posting data),
  // but if it fails, it should NOT be due to excessive term length.
  if (!result.has_value()) {
    EXPECT_EQ(result.error().message().find("exceeds maximum"), std::string::npos)
        << "Small term_len should not trigger the excessive length guard. "
        << "Actual error: " << result.error().message();
  }
}

/**
 * @brief Boundary test: term_len exactly at limit (10000) should be accepted
 */
TEST(IndexSerializationTest, LoadFromStreamTermLengthAtBoundary) {
  // term_len=10000 is exactly kMaxTermLength — should be accepted
  std::string data = BuildV1IndexWithTermLen(10000);
  std::istringstream iss(data);

  Index index(2);
  auto result = index.LoadFromStream(iss);

  // May fail for other reasons (malformed posting data), but not term length
  if (!result.has_value()) {
    EXPECT_EQ(result.error().message().find("exceeds maximum"), std::string::npos)
        << "term_len=10000 should not trigger the excessive length guard";
  }
}

/**
 * @brief Boundary test: term_len=10001 should be rejected
 */
TEST(IndexSerializationTest, LoadFromStreamTermLengthJustOverBoundary) {
  std::string data = BuildV1IndexWithTermLen(10001);
  std::istringstream iss(data);

  Index index(2);
  auto result = index.LoadFromStream(iss);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageCorrupted);
}

TEST(IndexSerializationTest, V1PayloadRejectsNgramSizeMismatch) {
  Index target(3);
  std::istringstream input(BuildLegacyIndexHeader(1, 2));
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, V1PayloadAcceptsSettingsItDoesNotCarry) {
  // V1 records ngram_size only, so kanji, cross-boundary and normalization
  // differences cannot be a mismatch for this version.
  Index target(2, 3, kDefaultRoaringThreshold, false, false, "fold", false);
  std::istringstream input(BuildLegacyIndexHeader(1, 2));
  auto result = target.LoadFromStream(input);

  ASSERT_TRUE(result.has_value()) << result.error().message();
}

TEST(IndexSerializationTest, V2PayloadRejectsNgramSizeMismatch) {
  Index target(3);
  std::istringstream input(BuildLegacyIndexHeader(2, 2));
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, V2PayloadAcceptsSettingsItDoesNotCarry) {
  Index target(2, 3, kDefaultRoaringThreshold, false, false, "fold", false);
  std::istringstream input(BuildLegacyIndexHeader(2, 2));
  auto result = target.LoadFromStream(input);

  ASSERT_TRUE(result.has_value()) << result.error().message();
}

TEST(IndexSerializationTest, V3PayloadRejectsKanjiNgramSizeMismatch) {
  Index target(2, 2);
  std::istringstream input(BuildLegacyIndexHeader(3, 2, 1, true));
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, V3PayloadRejectsCrossBoundaryMismatch) {
  Index target(2, 1, kDefaultRoaringThreshold, false);
  std::istringstream input(BuildLegacyIndexHeader(3, 2, 1, true));
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, V3PayloadAcceptsNormalizationSettingsItDoesNotCarry) {
  // Normalization arrived with V4, so a V3 payload cannot disagree about it.
  Index target(2, 1, kDefaultRoaringThreshold, true, false, "fold", false);
  std::istringstream input(BuildLegacyIndexHeader(3, 2, 1, true));
  auto result = target.LoadFromStream(input);

  ASSERT_TRUE(result.has_value()) << result.error().message();
}

TEST(IndexSerializationTest, LoadFromStreamRejectsNgramSizeMismatch) {
  Index source(2);
  source.AddDocument(1, "hello world");

  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  Index target(3);
  std::istringstream input(serialized.str());
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

#ifndef _WIN32
TEST(IndexSerializationTest, SaveToFilePreservesExistingTargetWhenWriteLimitIsReached) {
  const auto directory = std::filesystem::temp_directory_path() /
                         ("mygramdb_index_atomic_save_" + std::to_string(static_cast<long long>(getpid())));
  std::filesystem::create_directories(directory);
  const auto filepath = directory / "index.bin";
  const std::string original_contents = "previous-good-index";
  {
    std::ofstream output(filepath, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(output);
    output.write(original_contents.data(), static_cast<std::streamsize>(original_contents.size()));
    ASSERT_TRUE(output.good());
  }

  const pid_t child = fork();
  ASSERT_NE(child, -1);
  if (child == 0) {
    struct rlimit file_limit {};
    if (getrlimit(RLIMIT_FSIZE, &file_limit) != 0) {
      _exit(2);
    }
    file_limit.rlim_cur = std::min<rlim_t>(32, file_limit.rlim_max);
    if (setrlimit(RLIMIT_FSIZE, &file_limit) != 0 || std::signal(SIGXFSZ, SIG_IGN) == SIG_ERR)
      _exit(2);

    Index index(2);
    index.AddDocument(1, "abcdef");
    const auto result = index.SaveToFile(filepath.string());
    _exit(result.has_value() ? 1 : 0);
  }

  int child_status = 0;
  ASSERT_EQ(waitpid(child, &child_status, 0), child);
  ASSERT_TRUE(WIFEXITED(child_status));
  EXPECT_EQ(WEXITSTATUS(child_status), 0) << "the constrained child must report a failed save";

  std::ifstream input(filepath, std::ios::binary);
  ASSERT_TRUE(input);
  const std::string final_contents{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
  EXPECT_EQ(final_contents, original_contents);
  EXPECT_TRUE(FindTemporaryArtifacts(filepath).empty()) << "Unique temp files remain after failed save";
  std::filesystem::remove_all(directory);
}
#endif

TEST(IndexSerializationTest, LoadFromStreamRejectsKanjiNgramSizeMismatch) {
  Index source(2, 1);
  source.AddDocument(1, "漢字mixed");

  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  Index target(2, 2);
  std::istringstream input(serialized.str());
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, LoadFromStreamRejectsCrossBoundaryMismatch) {
  Index source(2, 1, kDefaultRoaringThreshold, true);
  source.AddDocument(1, "漢字mixed");

  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  Index target(2, 1, kDefaultRoaringThreshold, false);
  std::istringstream input(serialized.str());
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, LoadFromStreamRejectsNormalizeNfkcMismatch) {
  Index source(2, 1, kDefaultRoaringThreshold, true, true, "keep", true);
  source.AddDocument(1, "ＡＢＣ");

  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  Index target(2, 1, kDefaultRoaringThreshold, true, false, "keep", true);
  std::istringstream input(serialized.str());
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, LoadFromStreamRejectsNormalizeWidthMismatch) {
  Index source(2, 1, kDefaultRoaringThreshold, true, true, "fold", true);
  source.AddDocument(1, "ＡＢＣ");

  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  Index target(2, 1, kDefaultRoaringThreshold, true, true, "keep", true);
  std::istringstream input(serialized.str());
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, LoadFromStreamRejectsNormalizeLowerMismatch) {
  Index source(2, 1, kDefaultRoaringThreshold, true, true, "keep", true);
  source.AddDocument(1, "ABC");

  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  Index target(2, 1, kDefaultRoaringThreshold, true, true, "keep", false);
  std::istringstream input(serialized.str());
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageVersionMismatch);
}

TEST(IndexSerializationTest, LoadFromStreamRejectsV4HeaderWithoutTermCount) {
  Index source(2, 1, kDefaultRoaringThreshold, true, true, "keep", false);
  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized).has_value());

  std::string data = serialized.str();
  constexpr size_t kNormalizeWidthLengthOffset = 18;
  constexpr size_t kNormalizeWidthDataOffset = 22;
  constexpr size_t kCrcSize = sizeof(uint32_t);
  ASSERT_GT(data.size(), kNormalizeWidthDataOffset + kCrcSize);

  const size_t payload_size = data.size() - kCrcSize;
  const uint32_t width_length =
      mygram::utils::ToLittleEndian(static_cast<uint32_t>(payload_size - kNormalizeWidthDataOffset - 1));
  std::memcpy(data.data() + kNormalizeWidthLengthOffset, &width_length, sizeof(width_length));

  const uint32_t crc = mygram::utils::ToLittleEndian(mygram::utils::ComputeCRC32(data.data(), payload_size));
  std::memcpy(data.data() + payload_size, &crc, sizeof(crc));

  const std::string malicious_width(data.data() + kNormalizeWidthDataOffset,
                                    payload_size - kNormalizeWidthDataOffset - 1);
  Index target(2, 1, kDefaultRoaringThreshold, true, true, malicious_width, false);
  std::istringstream input(data);
  auto result = target.LoadFromStream(input);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageInvalidFormat);
  EXPECT_NE(result.error().message().find("term count"), std::string::npos);
}

TEST(IndexSerializationTest, SaveRefusesTermLoadWouldRejectAndAcceptsOneAtTheLimit) {
  // A single n-gram spanning the whole text makes the term exactly as long as the text.
  auto build = [](size_t term_bytes) {
    auto index = std::make_unique<Index>(static_cast<int>(term_bytes), static_cast<int>(term_bytes));
    index->AddDocument(1, std::string(term_bytes, 'a'));
    return index;
  };

  auto at_limit = build(10000);
  std::stringstream saved;
  ASSERT_TRUE(at_limit->SaveToStream(saved).has_value());
  Index loaded(10000, 10000);
  auto load_result = loaded.LoadFromStream(saved);
  ASSERT_TRUE(load_result.has_value()) << load_result.error().message();
  EXPECT_EQ(loaded.TermCount(), 1U);

  auto past_limit = build(10001);
  ASSERT_EQ(past_limit->TermCount(), 1U);
  std::stringstream refused;
  auto save_result = past_limit->SaveToStream(refused);
  ASSERT_FALSE(save_result.has_value());
  EXPECT_EQ(save_result.error().code(), ErrorCode::kIndexSerializationFailed);
  EXPECT_NE(save_result.error().message().find("Term length"), std::string::npos) << save_result.error().message();
}

TEST(IndexSerializationTest, UnconsumedBytesAfterTheLastTermAreRejected) {
  // V1 has no checksum of its own, so nothing else would notice them.
  Index v1_target(2);
  ASSERT_TRUE(v1_target.AddDocument(1, "live"));
  std::istringstream v1_input(BuildLegacyIndexHeader(1, 2) + "x");
  const auto v1_result = v1_target.LoadFromStream(v1_input);
  ASSERT_FALSE(v1_result.has_value());
  EXPECT_EQ(v1_result.error().code(), ErrorCode::kStorageCorrupted);
  EXPECT_EQ(v1_target.Count("li"), 1U);

  // The current version, with a checksum that covers the extra byte.
  Index source(2);
  ASSERT_TRUE(source.AddDocument(1, "hello"));
  std::ostringstream serialized;
  ASSERT_TRUE(source.SaveToStream(serialized));
  std::string payload = serialized.str();
  payload.resize(payload.size() - sizeof(uint32_t));
  payload.push_back('x');
  const uint32_t crc = mygram::utils::ToLittleEndian(mygram::utils::ComputeCRC32(payload));
  payload.append(reinterpret_cast<const char*>(&crc), sizeof(crc));
  std::istringstream input(payload);
  Index target(2);
  const auto result = target.LoadFromStream(input);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kStorageCorrupted);
  EXPECT_EQ(target.TermCount(), 0U);
}

TEST(IndexSerializationTest, SaveToStreamStopsAtTheFirstFailedWrite) {
  // A term too long to save is reported only by a save that still visits the terms.
  constexpr int kOverlongTerm = 10001;
  Index index(kOverlongTerm, kOverlongTerm);
  ASSERT_TRUE(index.AddDocument(1, std::string(kOverlongTerm, 'a')));
  ASSERT_EQ(index.TermCount(), 1U);

  std::ostringstream full_disk;
  full_disk.setstate(std::ios::badbit);
  const auto result = index.SaveToStream(full_disk);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kIndexSerializationFailed);
  EXPECT_NE(result.error().message().find("Stream write error"), std::string::npos) << result.error().message();
}
