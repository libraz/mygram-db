/**
 * @file query_normalizer_test.cpp
 * @brief Unit tests for QueryNormalizer
 */

#include "query/query_normalizer.h"

#include <gtest/gtest.h>

#include "query/query_parser.h"
#include "utils/string_utils.h"

namespace mygramdb::cache {

/**
 * @brief Test whitespace normalization
 */
TEST(QueryNormalizerTest, ConsecutiveSpacesRemainDistinctWhenExecutionTreatsThemAsDistinct) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "hello   world";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2);
}

TEST(QueryNormalizerTest, FacetSharesSearchDocIdCacheNamespace) {
  query::Query search;
  search.type = query::QueryType::SEARCH;
  search.table = "posts";
  search.search_text = "hello world";
  search.filters = {{"status", query::FilterOp::EQ, "active"}};

  query::Query facet = search;
  facet.type = query::QueryType::FACET;
  facet.facet_column = "category";

  EXPECT_EQ(QueryNormalizer::Normalize(search), QueryNormalizer::Normalize(facet));
  EXPECT_FALSE(QueryNormalizer::Normalize(facet).empty());
}

/**
 * @brief Test tab character normalization
 */
TEST(QueryNormalizerTest, TabsRemainDistinctWhenExecutionTreatsThemAsDistinct) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "hello\t\tworld";  // Tabs
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";  // Single space
  query2.limit = 100;

  query::Query query3;
  query3.type = query::QueryType::SEARCH;
  query3.table = "posts";
  query3.search_text = "hello \t world";  // Mixed space and tab
  query3.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);
  std::string normalized3 = QueryNormalizer::Normalize(query3);

  EXPECT_NE(normalized1, normalized2);
  EXPECT_NE(normalized2, normalized3);
}

/**
 * @brief Test full-width space (U+3000) normalization
 */
TEST(QueryNormalizerTest, FullWidthSpacesRemainDistinctWithoutAnIndexNormalizer) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "hello　　world";  // Full-width spaces (U+3000)
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";  // Half-width space
  query2.limit = 100;

  query::Query query3;
  query3.type = query::QueryType::SEARCH;
  query3.table = "posts";
  query3.search_text = "hello　world";  // Single full-width space
  query3.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);
  std::string normalized3 = QueryNormalizer::Normalize(query3);

  EXPECT_NE(normalized1, normalized2);
  EXPECT_NE(normalized2, normalized3);
}

/**
 * @brief Test mixed whitespace normalization
 */
TEST(QueryNormalizerTest, LeadingTrailingAndMixedWhitespaceRemainDistinct) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "  hello \t　world  \n";  // Leading/trailing spaces, tab, full-width space, newline
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2);
}

TEST(QueryNormalizerTest, CacheWhitespaceUsesOnlyTheSameNormalizerAsExecution) {
  query::Query ascii_space;
  ascii_space.type = query::QueryType::SEARCH;
  ascii_space.table = "posts";
  ascii_space.search_text = "hello world";

  query::Query fullwidth_space = ascii_space;
  fullwidth_space.search_text = "hello　world";
  query::Query repeated_space = ascii_space;
  repeated_space.search_text = "hello   world";

  const auto index_normalizer = [](std::string_view text) {
    return mygram::utils::NormalizeText(text, true, "narrow", true);
  };
  EXPECT_EQ(QueryNormalizer::Normalize(ascii_space, index_normalizer),
            QueryNormalizer::Normalize(fullwidth_space, index_normalizer));
  EXPECT_NE(QueryNormalizer::Normalize(ascii_space, index_normalizer),
            QueryNormalizer::Normalize(repeated_space, index_normalizer));
}

/**
 * @brief Test filter ordering normalization
 */
TEST(QueryNormalizerTest, FilterOrdering) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "test";
  query1.filters = {
      {"user_id", query::FilterOp::EQ, "123"},
      {"status", query::FilterOp::EQ, "active"},
  };
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "test";
  query2.filters = {
      {"status", query::FilterOp::EQ, "active"},
      {"user_id", query::FilterOp::EQ, "123"},
  };
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Different filter order should produce same normalized query
  EXPECT_EQ(normalized1, normalized2);
}

TEST(QueryNormalizerTest, NullFilterOperatorsGetDistinctKeys) {
  const auto normalize_with = [](query::FilterOp op) {
    query::Query query;
    query.type = query::QueryType::SEARCH;
    query.table = "posts";
    query.search_text = "test";
    query.filters = {{"deleted_at", op, ""}};
    return QueryNormalizer::Normalize(query);
  };
  const std::string is_null = normalize_with(query::FilterOp::IS_NULL);
  const std::string is_not_null = normalize_with(query::FilterOp::IS_NOT_NULL);
  EXPECT_NE(is_null, is_not_null);
  EXPECT_NE(is_null, normalize_with(query::FilterOp::EQ));
  EXPECT_NE(is_not_null, normalize_with(query::FilterOp::NE));
  EXPECT_EQ(is_null, normalize_with(query::FilterOp::IS_NULL));
}

/**
 * @brief Test LIMIT is excluded from cache key
 *
 * LIMIT and OFFSET are excluded from cache keys because the cache stores
 * full results (before pagination). Different LIMIT values should produce
 * the same cache key, and pagination is applied when retrieving from cache.
 */
TEST(QueryNormalizerTest, LimitExcludedFromCacheKey) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "test";
  query1.limit = 100;
  query1.limit_explicit = false;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "test";
  query2.limit = 50;
  query2.limit_explicit = false;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Different LIMIT values should produce the SAME cache key
  // (LIMIT is excluded from normalization)
  EXPECT_EQ(normalized1, normalized2);
}

/**
 * @brief Test OFFSET is excluded from cache key
 *
 * OFFSET is excluded from cache keys for the same reason as LIMIT.
 * Different pages of the same query should share the same cache entry.
 */
TEST(QueryNormalizerTest, OffsetExcludedFromCacheKey) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "test";
  query1.limit = 20;
  query1.offset = 0;  // Page 1

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "test";
  query2.limit = 20;
  query2.offset = 20;  // Page 2

  query::Query query3;
  query3.type = query::QueryType::SEARCH;
  query3.table = "posts";
  query3.search_text = "test";
  query3.limit = 20;
  query3.offset = 100;  // Page 6

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);
  std::string normalized3 = QueryNormalizer::Normalize(query3);

  // Different OFFSET values should produce the SAME cache key
  // (OFFSET is excluded from normalization)
  EXPECT_EQ(normalized1, normalized2);
  EXPECT_EQ(normalized2, normalized3);
}

TEST(QueryNormalizerTest, FuzzyDistanceIncludedInCacheKey) {
  query::Query exact_query;
  exact_query.type = query::QueryType::SEARCH;
  exact_query.table = "posts";
  exact_query.search_text = "hello";

  query::Query fuzzy_one = exact_query;
  fuzzy_one.fuzzy_max_distance = 1;

  query::Query fuzzy_two = exact_query;
  fuzzy_two.fuzzy_max_distance = 2;

  const std::string exact_key = QueryNormalizer::Normalize(exact_query);
  const std::string fuzzy_one_key = QueryNormalizer::Normalize(fuzzy_one);
  const std::string fuzzy_two_key = QueryNormalizer::Normalize(fuzzy_two);

  EXPECT_NE(exact_key, fuzzy_one_key);
  EXPECT_NE(exact_key, fuzzy_two_key);
  EXPECT_NE(fuzzy_one_key, fuzzy_two_key);
}

/**
 * @brief Test explicit limit is also excluded from cache key
 *
 * Even explicit LIMIT values are excluded from cache keys.
 * The cache stores full results, and LIMIT is applied on retrieval.
 */
TEST(QueryNormalizerTest, ExplicitLimitAlsoExcluded) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "test";
  query1.limit = 100;
  query1.limit_explicit = true;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "test";
  query2.limit = 50;
  query2.limit_explicit = true;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Even explicit LIMIT values should produce the SAME cache key
  EXPECT_EQ(normalized1, normalized2);
}

/**
 * @brief Test SORT is excluded from cache key
 */
TEST(QueryNormalizerTest, SortExcludedFromCacheKey) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "test";
  query1.order_by = query::OrderByClause{"created_at", query::SortOrder::DESC};
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "test";
  query2.order_by = query::OrderByClause{"created_at", query::SortOrder::ASC};
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // SORT is applied after cache lookup, so order variants share a cache key.
  EXPECT_EQ(normalized1, normalized2);
}

/**
 * @brief Test AND terms normalization
 */
TEST(QueryNormalizerTest, AndTerms) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "golang";
  query1.and_terms = {"programming", "tutorial"};
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "golang";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Queries with different AND terms should differ
  EXPECT_NE(normalized1, normalized2);
}

/**
 * @brief Test AND terms ordering normalization
 */
TEST(QueryNormalizerTest, AndTermsOrdering) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "golang";
  query1.and_terms = {"programming", "tutorial", "beginner"};
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "golang";
  query2.and_terms = {"tutorial", "beginner", "programming"};
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Different AND term order should produce same normalized query (sorted alphabetically)
  EXPECT_EQ(normalized1, normalized2);
}

/**
 * @brief Test NOT terms ordering normalization
 */
TEST(QueryNormalizerTest, NotTermsOrdering) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "golang";
  query1.not_terms = {"deprecated", "old", "archived"};
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "golang";
  query2.not_terms = {"old", "archived", "deprecated"};
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Different NOT term order should produce same normalized query (sorted alphabetically)
  EXPECT_EQ(normalized1, normalized2);
}

TEST(QueryNormalizerTest, SearchAndNotTermsUseIndexTextNormalizerWhenProvided) {
  auto text_normalizer = [](std::string_view text) {
    return mygram::utils::NormalizeText(text, /* normalize_nfkc= */ true, "keep", /* normalize_lower= */ true);
  };

  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "HELLO";
  query1.and_terms = {"ＣＡＦＥ", "WORLD"};
  query1.not_terms = {"ＮＯＩＳＥ"};

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello";
  query2.and_terms = {"world", "cafe"};
  query2.not_terms = {"noise"};

  std::string normalized1 = QueryNormalizer::Normalize(query1, text_normalizer);
  std::string normalized2 = QueryNormalizer::Normalize(query2, text_normalizer);

  EXPECT_EQ(normalized1, normalized2);
  EXPECT_NE(normalized1.find("hello"), std::string::npos);
  EXPECT_NE(normalized1.find("cafe"), std::string::npos);
  EXPECT_NE(normalized1.find("noise"), std::string::npos);
}

/**
 * @brief Test exact canonical table identity preservation
 */
TEST(QueryNormalizerTest, TableNameCaseSensitiveIdentity) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "Posts";
  query1.search_text = "test";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "test";
  query2.limit = 100;

  query::Query query3;
  query3.type = query::QueryType::SEARCH;
  query3.table = "POSTS";
  query3.search_text = "test";
  query3.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);
  std::string normalized3 = QueryNormalizer::Normalize(query3);

  // The table catalog treats these as distinct configured identities.
  EXPECT_NE(normalized1, normalized2);
  EXPECT_NE(normalized2, normalized3);
  EXPECT_NE(normalized1, normalized3);
}

/**
 * @brief Test empty search text
 */
TEST(QueryNormalizerTest, EmptySearchText) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "";
  query1.filters = {{"status", query::FilterOp::EQ, "active"}};
  query1.limit = 100;

  std::string normalized = QueryNormalizer::Normalize(query1);

  // Should produce valid normalized query without search text
  EXPECT_FALSE(normalized.empty());
  EXPECT_NE(normalized.find("posts"), std::string::npos);
  EXPECT_NE(normalized.find("status"), std::string::npos);
  EXPECT_NE(normalized.find("active"), std::string::npos);
}

/**
 * @brief Test Unicode characters in search text
 */
TEST(QueryNormalizerTest, UnicodeSearchText) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "日本語検索";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "日本語検索";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  // Same Unicode text should produce same normalized query
  EXPECT_EQ(normalized1, normalized2);
  EXPECT_NE(normalized1.find("日本語検索"), std::string::npos);
}

/**
 * @brief Test special characters in filter values
 */
TEST(QueryNormalizerTest, SpecialCharactersInFilterValues) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "test";
  query1.filters = {{"title", query::FilterOp::EQ, "LIMIT 100"}};
  query1.limit = 100;

  std::string normalized = QueryNormalizer::Normalize(query1);

  // Should handle filter values containing keywords
  EXPECT_FALSE(normalized.empty());
  EXPECT_NE(normalized.find("title"), std::string::npos);
  EXPECT_NE(normalized.find("LIMIT 100"), std::string::npos);
}

/**
 * @brief Test COUNT query normalization
 */
TEST(QueryNormalizerTest, CountQuery) {
  query::Query query1;
  query1.type = query::QueryType::COUNT;
  query1.table = "posts";
  query1.search_text = "golang";
  query1.limit = 100;

  std::string normalized = QueryNormalizer::Normalize(query1);

  EXPECT_FALSE(normalized.empty());
  EXPECT_FALSE(normalized.empty());
}

/**
 * @brief Test non-cacheable query types
 */
TEST(QueryNormalizerTest, NonCacheableQuery) {
  query::Query query1;
  query1.type = query::QueryType::GET;
  query1.table = "posts";
  query1.primary_key = "123";

  std::string normalized = QueryNormalizer::Normalize(query1);

  // GET queries should return empty string (not cacheable)
  EXPECT_TRUE(normalized.empty());
}

/**
 * @brief Test very long normalized query
 */
TEST(QueryNormalizerTest, LongNormalizedQuery) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  query1.search_text = "golang programming tutorial for beginners with examples";

  // Add many AND terms
  for (int i = 0; i < 20; ++i) {
    query1.and_terms.push_back("term" + std::to_string(i));
  }

  // Add many filters
  for (int i = 0; i < 10; ++i) {
    query1.filters.push_back({"col" + std::to_string(i), query::FilterOp::EQ, "val" + std::to_string(i)});
  }

  query1.limit = 100;

  std::string normalized = QueryNormalizer::Normalize(query1);

  // Should handle long queries without issues
  EXPECT_FALSE(normalized.empty());
  EXPECT_GT(normalized.length(), 100);
}

// =============================================================================
// Unicode whitespace identity follows execution semantics
// =============================================================================

/**
 * @brief No-Break Space stays distinct when execution preserves it
 */
TEST(QueryNormalizerTest, NoBreakingSpaceRemainsDistinctWithoutAnIndexNormalizer) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  // U+00A0 is 0xC2 0xA0 in UTF-8
  query1.search_text = "hello\xC2\xA0world";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2);
}

/**
 * @brief Distinct Unicode spaces do not collide without an index normalizer
 */
TEST(QueryNormalizerTest, VariousUnicodeSpacesRemainDistinctWithoutAnIndexNormalizer) {
  // U+2003 (Em Space) = 0xE2 0x80 0x83
  query::Query query_em;
  query_em.type = query::QueryType::SEARCH;
  query_em.table = "posts";
  query_em.search_text = "hello\xE2\x80\x83world";
  query_em.limit = 100;

  // U+2002 (En Space) = 0xE2 0x80 0x82
  query::Query query_en;
  query_en.type = query::QueryType::SEARCH;
  query_en.table = "posts";
  query_en.search_text = "hello\xE2\x80\x82world";
  query_en.limit = 100;

  // U+200B (Zero Width Space) = 0xE2 0x80 0x8B
  query::Query query_zw;
  query_zw.type = query::QueryType::SEARCH;
  query_zw.table = "posts";
  query_zw.search_text = "hello\xE2\x80\x8Bworld";
  query_zw.limit = 100;

  // U+202F (Narrow No-Break Space) = 0xE2 0x80 0xAF
  query::Query query_nnbs;
  query_nnbs.type = query::QueryType::SEARCH;
  query_nnbs.table = "posts";
  query_nnbs.search_text = "hello\xE2\x80\xAFworld";
  query_nnbs.limit = 100;

  // U+205F (Medium Mathematical Space) = 0xE2 0x81 0x9F
  query::Query query_mms;
  query_mms.type = query::QueryType::SEARCH;
  query_mms.table = "posts";
  query_mms.search_text = "hello\xE2\x81\x9Fworld";
  query_mms.limit = 100;

  // Reference: normal space
  query::Query query_ref;
  query_ref.type = query::QueryType::SEARCH;
  query_ref.table = "posts";
  query_ref.search_text = "hello world";
  query_ref.limit = 100;

  std::string ref = QueryNormalizer::Normalize(query_ref);

  EXPECT_NE(QueryNormalizer::Normalize(query_em), ref);
  EXPECT_NE(QueryNormalizer::Normalize(query_en), ref);
  EXPECT_NE(QueryNormalizer::Normalize(query_zw), ref);
  EXPECT_NE(QueryNormalizer::Normalize(query_nnbs), ref);
  EXPECT_NE(QueryNormalizer::Normalize(query_mms), ref);
}

/**
 * @brief Ogham Space Mark stays distinct when execution preserves it
 */
TEST(QueryNormalizerTest, OghamSpaceMarkRemainsDistinctWithoutAnIndexNormalizer) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  // U+1680 is 0xE1 0x9A 0x80 in UTF-8
  query1.search_text = "hello\xE1\x9A\x80world";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2);
}

/**
 * @brief Line Separator stays distinct when execution preserves it
 */
TEST(QueryNormalizerTest, LineSeparatorRemainsDistinctWithoutAnIndexNormalizer) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  // U+2028 is 0xE2 0x80 0xA8 in UTF-8
  query1.search_text = "hello\xE2\x80\xA8world";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2);
}

/**
 * @brief Paragraph Separator stays distinct when execution preserves it
 */
TEST(QueryNormalizerTest, ParagraphSeparatorRemainsDistinctWithoutAnIndexNormalizer) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "posts";
  // U+2029 is 0xE2 0x80 0xA9 in UTF-8
  query1.search_text = "hello\xE2\x80\xA9world";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "posts";
  query2.search_text = "hello world";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2);
}

// =============================================================================
// Primary key normalization in sort clause
// =============================================================================

/**
 * @brief Sort by PK column should produce the same key as default sort
 */
TEST(QueryNormalizerTest, SortByPKProducesSameKeyAsDefault) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "articles";
  query1.search_text = "test";
  query1.limit = 100;
  // No sort specified (default)

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "articles";
  query2.search_text = "test";
  query2.order_by = query::OrderByClause{"article_id", query::SortOrder::DESC};
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_EQ(normalized1, normalized2) << "Default sort and explicit PK sort should produce the same cache key";
}

/**
 * @brief Sort by non-PK column should produce the same key as default
 */
TEST(QueryNormalizerTest, SortByNonPKProducesSameKeyAsDefault) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "articles";
  query1.search_text = "test";
  query1.limit = 100;
  // No sort specified (default)

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "articles";
  query2.search_text = "test";
  query2.order_by = query::OrderByClause{"created_at", query::SortOrder::DESC};
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_EQ(normalized1, normalized2)
      << "Default sort and non-PK sort should share a cache key because sorting is post-cache";
}

// =============================================================================
// Sort column name case sensitivity
// =============================================================================

/**
 * @brief "SORT ID DESC" and "SORT id DESC" should produce the same cache key
 *
 * SORT is excluded from the cache key, so column name case variants should not
 * partition cache entries.
 */
TEST(QueryNormalizerTest, SortColumnCaseInsensitive) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "articles";
  query1.search_text = "test";
  query1.order_by = query::OrderByClause{"ID", query::SortOrder::DESC};
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::SEARCH;
  query2.table = "articles";
  query2.search_text = "test";
  query2.order_by = query::OrderByClause{"id", query::SortOrder::DESC};
  query2.limit = 100;

  query::Query query3;
  query3.type = query::QueryType::SEARCH;
  query3.table = "articles";
  query3.search_text = "test";
  query3.order_by = query::OrderByClause{"Id", query::SortOrder::DESC};
  query3.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);
  std::string normalized3 = QueryNormalizer::Normalize(query3);

  // All case variants should produce the same cache key
  EXPECT_EQ(normalized1, normalized2) << "ID vs id should produce same cache key";
  EXPECT_EQ(normalized2, normalized3) << "id vs Id should produce same cache key";

  EXPECT_EQ(normalized1.find("SORT"), std::string::npos) << "SORT should be excluded from the cache key";
}

// =============================================================================
// SEARCH and COUNT produce the same cache key
// =============================================================================

/**
 * @brief SEARCH and COUNT for the same query should not share cache keys
 */
TEST(QueryNormalizerTest, SearchAndCountProduceDifferentNormalizedStrings) {
  query::Query query1;
  query1.type = query::QueryType::SEARCH;
  query1.table = "articles";
  query1.search_text = "test";
  query1.limit = 100;

  query::Query query2;
  query2.type = query::QueryType::COUNT;
  query2.table = "articles";
  query2.search_text = "test";
  query2.limit = 100;

  std::string normalized1 = QueryNormalizer::Normalize(query1);
  std::string normalized2 = QueryNormalizer::Normalize(query2);

  EXPECT_NE(normalized1, normalized2) << "SEARCH and COUNT must not collide in the cache";
}

/**
 * @brief SEARCH and COUNT should use distinct command fields
 */
TEST(QueryNormalizerTest, SearchAndCountPrefixesAreDistinct) {
  query::Query search_query;
  search_query.type = query::QueryType::SEARCH;
  search_query.table = "articles";
  search_query.search_text = "test";
  search_query.limit = 100;

  query::Query count_query = search_query;
  count_query.type = query::QueryType::COUNT;

  EXPECT_NE(QueryNormalizer::Normalize(search_query), QueryNormalizer::Normalize(count_query));
}

TEST(QueryNormalizerTest, SearchTextCannotCollideWithFilterStructure) {
  query::Query literal;
  literal.type = query::QueryType::SEARCH;
  literal.table = "db.posts";
  literal.search_text = "x FILTER a = b";

  query::Query structured = literal;
  structured.search_text = "x";
  structured.filters = {{"a", query::FilterOp::EQ, "b"}};

  EXPECT_NE(QueryNormalizer::Normalize(literal), QueryNormalizer::Normalize(structured));
}

TEST(QueryNormalizerTest, FilterValueCannotCollideWithAdditionalFilter) {
  query::Query one_filter;
  one_filter.type = query::QueryType::SEARCH;
  one_filter.table = "db.posts";
  one_filter.search_text = "x";
  one_filter.filters = {{"a", query::FilterOp::EQ, "b FILTER c = d"}};

  query::Query two_filters = one_filter;
  two_filters.filters = {{"a", query::FilterOp::EQ, "b"}, {"c", query::FilterOp::EQ, "d"}};

  EXPECT_NE(QueryNormalizer::Normalize(one_filter), QueryNormalizer::Normalize(two_filters));
}

TEST(QueryNormalizerTest, BinaryFieldBoundariesAreInjective) {
  query::Query first;
  first.type = query::QueryType::SEARCH;
  first.table = "db.posts";
  first.search_text = std::string("a\0b", 3);
  first.and_terms = {"c"};

  query::Query second = first;
  second.search_text = "a";
  second.and_terms = {std::string("b\0c", 3)};

  EXPECT_NE(QueryNormalizer::Normalize(first), QueryNormalizer::Normalize(second));
}

TEST(QueryNormalizerTest, EquivalentProtocolQueriesShareOnlyCanonicalStructure) {
  // HTTP builds this Query directly from JSON. TCP reaches the same Query
  // shape through QueryParser; clause ordering and presentation fields must
  // not create different cache entries.
  query::Query http_query;
  http_query.type = query::QueryType::SEARCH;
  http_query.table = "db.posts";
  http_query.search_text = "hello world";
  http_query.and_terms = {"second", "first"};
  http_query.filters = {{"status", query::FilterOp::EQ, "active"}, {"tenant", query::FilterOp::EQ, "7"}};
  http_query.limit = 25;
  http_query.offset = 50;

  query::Query tcp_query = http_query;
  tcp_query.search_text = "hello world";
  tcp_query.and_terms = {"first", "second"};
  std::reverse(tcp_query.filters.begin(), tcp_query.filters.end());
  tcp_query.limit = 100;
  tcp_query.offset = 0;

  EXPECT_EQ(QueryNormalizer::Normalize(http_query), QueryNormalizer::Normalize(tcp_query));

  tcp_query.search_text = "hello   world";
  EXPECT_NE(QueryNormalizer::Normalize(http_query), QueryNormalizer::Normalize(tcp_query));
  tcp_query.search_text = http_query.search_text;

  tcp_query.filters.front().value = "8";
  EXPECT_NE(QueryNormalizer::Normalize(http_query), QueryNormalizer::Normalize(tcp_query));
}

TEST(QueryNormalizerTest, ExecutionModeSeparatesBooleanFromWidthNormalizedLiteral) {
  query::Query ascii_boolean;
  ascii_boolean.type = query::QueryType::SEARCH;
  ascii_boolean.table = "posts";
  ascii_boolean.search_text = "foo OR bar";
  query::Query width_literal = ascii_boolean;
  width_literal.search_text = "foo ＯＲ bar";

  const QueryNormalizer::TextNormalizer colliding_normalizer = [](std::string_view) { return "foo or bar"; };
  CacheSemanticContext boolean_context;
  boolean_context.execution_mode = CacheExecutionMode::kBooleanAst;
  CacheSemanticContext literal_context;
  literal_context.execution_mode = CacheExecutionMode::kRegular;

  EXPECT_NE(QueryNormalizer::Normalize(ascii_boolean, colliding_normalizer, boolean_context),
            QueryNormalizer::Normalize(width_literal, colliding_normalizer, literal_context));
}

TEST(QueryNormalizerTest, SemanticExecutionModesUseDistinctNamespaces) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "posts";
  query.search_text = "alpha";

  std::vector<std::string> keys;
  for (auto mode : {CacheExecutionMode::kRegular, CacheExecutionMode::kBooleanAst, CacheExecutionMode::kFuzzy,
                    CacheExecutionMode::kSynonym}) {
    CacheSemanticContext context;
    context.execution_mode = mode;
    keys.push_back(QueryNormalizer::Normalize(query, nullptr, context));
  }
  std::sort(keys.begin(), keys.end());
  EXPECT_EQ(std::unique(keys.begin(), keys.end()), keys.end());
}

TEST(QueryNormalizerTest, VerificationPolicyAndSynonymRevisionAreKeyMaterial) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "posts";
  query.search_text = "alpha";

  CacheSemanticContext first;
  first.execution_mode = CacheExecutionMode::kSynonym;
  first.verification_policy = "off";
  first.synonym_revision = 1;
  auto second = first;
  second.verification_policy = "all";
  auto third = first;
  third.synonym_revision = 2;

  EXPECT_NE(QueryNormalizer::Normalize(query, nullptr, first), QueryNormalizer::Normalize(query, nullptr, second));
  EXPECT_NE(QueryNormalizer::Normalize(query, nullptr, first), QueryNormalizer::Normalize(query, nullptr, third));
}

}  // namespace mygramdb::cache
