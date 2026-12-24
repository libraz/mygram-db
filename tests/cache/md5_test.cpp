/**
 * @file md5_test.cpp
 * @brief Unit tests for MD5 implementation
 */

#include "cache/md5.h"

#include <gtest/gtest.h>

#include <cstring>
#include <string>
#include <utility>
#include <vector>

#include "cache/cache_key.h"

namespace mygramdb::cache {

/**
 * @brief Test MD5 against known test vectors from RFC 1321
 */
TEST(MD5Test, RFC1321TestVectors) {
  // Test vector 1: empty string
  {
    uint8_t digest[16];
    MD5::Hash("", digest);
    const uint8_t expected[16] = {0xd4, 0x1d, 0x8c, 0xd9, 0x8f, 0x00, 0xb2, 0x04,
                                  0xe9, 0x80, 0x09, 0x98, 0xec, 0xf8, 0x42, 0x7e};
    EXPECT_EQ(0, std::memcmp(digest, expected, 16));
  }

  // Test vector 2: "a"
  {
    uint8_t digest[16];
    MD5::Hash("a", digest);
    const uint8_t expected[16] = {0x0c, 0xc1, 0x75, 0xb9, 0xc0, 0xf1, 0xb6, 0xa8,
                                  0x31, 0xc3, 0x99, 0xe2, 0x69, 0x77, 0x26, 0x61};
    EXPECT_EQ(0, std::memcmp(digest, expected, 16));
  }

  // Test vector 3: "abc"
  {
    uint8_t digest[16];
    MD5::Hash("abc", digest);
    const uint8_t expected[16] = {0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0,
                                  0xd6, 0x96, 0x3f, 0x7d, 0x28, 0xe1, 0x7f, 0x72};
    EXPECT_EQ(0, std::memcmp(digest, expected, 16));
  }

  // Test vector 4: "message digest"
  {
    uint8_t digest[16];
    MD5::Hash("message digest", digest);
    const uint8_t expected[16] = {0xf9, 0x6b, 0x69, 0x7d, 0x7c, 0xb7, 0x93, 0x8d,
                                  0x52, 0x5a, 0x2f, 0x31, 0xaa, 0xf1, 0x61, 0xd0};
    EXPECT_EQ(0, std::memcmp(digest, expected, 16));
  }

  // Test vector 5: "abcdefghijklmnopqrstuvwxyz"
  {
    uint8_t digest[16];
    MD5::Hash("abcdefghijklmnopqrstuvwxyz", digest);
    const uint8_t expected[16] = {0xc3, 0xfc, 0xd3, 0xd7, 0x61, 0x92, 0xe4, 0x00,
                                  0x7d, 0xfb, 0x49, 0x6c, 0xca, 0x67, 0xe1, 0x3b};
    EXPECT_EQ(0, std::memcmp(digest, expected, 16));
  }
}

/**
 * @brief Test MD5 incremental API
 */
TEST(MD5Test, IncrementalUpdate) {
  // Hash "abc" in one call
  uint8_t digest1[16];
  MD5::Hash("abc", digest1);

  // Hash "abc" incrementally
  MD5 md5;
  md5.Update("a");
  md5.Update("b");
  md5.Update("c");
  uint8_t digest2[16];
  md5.Finalize(digest2);

  EXPECT_EQ(0, std::memcmp(digest1, digest2, 16));
}

/**
 * @brief Lengths around the 56-byte padding limit and the 64-byte block, plus the two long RFC 1321 vectors
 */
TEST(MD5Test, PaddingAndBlockBoundaryVectors) {
  const std::vector<std::pair<std::string, std::string>> vectors = {
      {std::string(55, 'x'), "04364420e25c512fd958a70738aa8f72"},
      {std::string(56, 'x'), "668a72d5ba17f08e62dabcafad6db14b"},
      {std::string(57, 'x'), "693037871c4a9d3d8685018905cb530a"},
      {std::string(63, 'x'), "7dc2ca208106a2f703567bdff99d8981"},
      {std::string(64, 'x'), "c1bb4f81d892b2d57947682aeb252456"},
      {std::string(65, 'x'), "1bc932052302d074bdec39795fe00cf6"},
      {std::string(119, 'x'), "ab347a5f68c8a443cfcddc633f12c24f"},
      {std::string(120, 'x'), "fb98667f98096de92620b64f46e1c5b5"},
      {std::string(128, 'x'), "d69cb61a6ee87200676eb0d4b90edbcb"},
      {std::string(1000, 'x'), "398533d48111e9f664b1f64cb10c4b63"},
      {"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789", "d174ab98d277d9f5a5611c2c9f419d9f"},
      {"12345678901234567890123456789012345678901234567890123456789012345678901234567890",
       "57edf4a22be3c955ac49da2e2107b67a"},
  };
  for (const auto& [input, expected] : vectors) {
    EXPECT_EQ(CacheKeyGenerator::Generate(input).ToString(), expected) << "length " << input.size();

    // Every split point must reach the same digest as one call.
    for (size_t split = 0; split <= input.size(); ++split) {
      uint8_t whole[16];
      uint8_t parts[16];
      MD5::Hash(input, whole);
      MD5 md5;
      md5.Update(input.substr(0, split));
      md5.Update(input.substr(split));
      md5.Finalize(parts);
      ASSERT_EQ(0, std::memcmp(whole, parts, 16)) << "length " << input.size() << " split at " << split;
    }
  }
}

}  // namespace mygramdb::cache
