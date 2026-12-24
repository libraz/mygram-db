/**
 * @file cache_test_fixtures.h
 * @brief Shared helpers of the CacheManager tests
 */

#ifndef MYGRAM_TESTS_CACHE_CACHE_TEST_FIXTURES_H_
#define MYGRAM_TESTS_CACHE_CACHE_TEST_FIXTURES_H_

#include <string>
#include <utility>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "query/query_normalizer.h"
#include "query/query_parser.h"

namespace mygramdb::cache {

/**
 * @brief Helper to create NgramConfigMap for testing
 */
inline NgramConfigMap CreateTestNgramConfigs(int ngram_size = 3, int kanji_ngram_size = 2) {
  NgramConfigMap configs;
  for (const auto& table_name : {"posts", "comments"}) {
    configs[table_name] = NgramConfig{
        /*ngram_size=*/ngram_size,
        /*kanji_ngram_size=*/kanji_ngram_size,
        /*cross_boundary_ngrams=*/true,
    };
  }
  return configs;
}

/**
 * @brief Helper to create a basic query
 */
inline query::Query CreateQuery(const std::string& table, const std::string& search_text) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = table;
  query.search_text = search_text;
  query.limit = 100;
  query.limit_explicit = false;
  const std::string normalized = QueryNormalizer::Normalize(query);
  const CacheKey key = CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;
  return query;
}

}  // namespace mygramdb::cache

#endif  // MYGRAM_TESTS_CACHE_CACHE_TEST_FIXTURES_H_
