/**
 * @file search_cache_test.cpp
 * @brief Tests of the query cache in the pipeline: keys, admission, staleness and miss reasons
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "support/cache_insert.h"

namespace mygramdb::server::search_pipeline {

// --- IsCacheStale ---

TEST_F(SearchPipelineFilterTest, CacheNotStaleForValidDocs) {
  EXPECT_FALSE(IsCacheStale(doc_ids_, doc_store_.get()));
}

TEST_F(SearchPipelineFilterTest, CacheStaleForRemovedDoc) {
  doc_store_->RemoveDocument(doc_ids_[0]);
  // After removal, the doc_id still in the list but won't have a primary key
  EXPECT_TRUE(IsCacheStale(doc_ids_, doc_store_.get()));
}

TEST_F(SearchPipelineFilterTest, CacheNotStaleForEmpty) {
  EXPECT_FALSE(IsCacheStale({}, doc_store_.get()));
}

TEST(SearchPipelineCacheTest, CacheStalenessSamplingIsBoundedForWideResults) {
  EXPECT_EQ(CacheStaleSampleSize(0), 0U);
  EXPECT_EQ(CacheStaleSampleSize(5), 5U);
  EXPECT_EQ(CacheStaleSampleSize(100), 10U);
  EXPECT_EQ(CacheStaleSampleSize(10000), 1000U);
  EXPECT_EQ(CacheStaleSampleSize(1000000), 1024U);
}

TEST(SearchPipelineCacheTest, MergeSortedTermNgramsForCacheUsesKWaySortedUniqueMerge) {
  std::vector<SearchTermInfo> term_infos = {
      {{"aa", "cc", "ee"}, 10},
      {{"aa", "bb", "ee", "ff"}, 20},
      {{"bb", "dd"}, 30},
      {{}, 0},
  };

  auto merged = MergeSortedTermNgramsForCache(term_infos);

  EXPECT_EQ(merged, (std::vector<std::string>{"aa", "bb", "cc", "dd", "ee", "ff"}));
}

TEST(SearchPipelineCacheTest, MergeSortedTermNgramsForCacheHandlesEmptyInput) {
  EXPECT_TRUE(MergeSortedTermNgramsForCache({}).empty());
  EXPECT_TRUE(MergeSortedTermNgramsForCache({{{}, 0}, {{}, 0}}).empty());
}

/**
 * @brief A term whose n-grams carry no postings is an early exit
 *
 * Its posting list may be populated by the next document, so the empty result
 * must not be cached.
 */
TEST_F(FullPipelineTest, BooleanEmptyTermResultSkipsCache) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning AND zzqqwx";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_TRUE(output->results.empty());
  EXPECT_TRUE(output->empty_term_detected);
}

TEST_F(FullPipelineTest, NotTermNgramsAreRegisteredForCacheInvalidation) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;

  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  auto article_doc = doc_store_->AddDocument("pk_article", {}, "article cat");
  ASSERT_TRUE(article_doc.has_value());
  index_->AddDocument(*article_doc, "article cat");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "article";
  query.not_terms = {"do"};
  query.limit = 100;

  auto params = MakeParams();
  params.cache_manager = &cache_manager;
  const query::Query cache_query = BuildCanonicalCacheQuery(query, params);
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  ASSERT_FALSE(output->cache_hit);
  ASSERT_TRUE(cache_manager.Lookup(cache_query).has_value());

  cache_manager.Invalidate("test", "article cat", "article do");

  for (int i = 0; i < 50 && cache_manager.Lookup(cache_query).has_value(); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  EXPECT_FALSE(cache_manager.Lookup(cache_query).has_value());
}

/**
 * @brief A full-width paren/quote around a grouped operand must not collapse
 * onto the same cache key as its ASCII-paren equivalent.
 *
 * query_ast.cpp's Tokenizer::IsTermChar only excludes ASCII '(' ')' and quote
 * bytes; a full-width paren (multi-byte UTF-8, no byte equal to the ASCII
 * one) is swallowed into the surrounding term instead of becoming LPAREN/
 * RPAREN, so "cat AND (dog OR fox)" and "cat AND \xEF\xBC\x88" "dog OR
 * fox\xEF\xBC\x89" (full-width parens) parse into different trees --
 * grouped-OR-under-AND versus an OR of an AND-with-a-literal-paren-glued-
 * term and a lone term. Both still contain a real ASCII AND/OR, so
 * execution_mode alone does not separate them; only the AST-based cache key
 * does, as it does for whitespace variants.
 */
TEST_F(FullPipelineTest, FullWidthParenthesesGetDistinctCacheEntryFromAsciiParentheses) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;

  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  auto doc = doc_store_->AddDocument("pk_catdogfox2", {}, "cat dog or fox nearby");
  ASSERT_TRUE(doc.has_value());
  index_->AddDocument(*doc, "cat dog or fox nearby");

  auto params = MakeParams();
  params.cache_manager = &cache_manager;

  query::Query ascii_query;
  ascii_query.type = query::QueryType::SEARCH;
  ascii_query.table = "test";
  ascii_query.search_text = "cat AND (dog OR fox)";
  ascii_query.limit = 100;

  query::Query fullwidth_query = ascii_query;
  fullwidth_query.search_text =
      "cat AND \xEF\xBC\x88"
      "dog OR fox\xEF\xBC\x89";

  const query::Query ascii_cache_query = BuildCanonicalCacheQuery(ascii_query, params);
  const query::Query fullwidth_cache_query = BuildCanonicalCacheQuery(fullwidth_query, params);
  ASSERT_TRUE(ascii_cache_query.cache_key.has_value());
  ASSERT_TRUE(fullwidth_cache_query.cache_key.has_value());
  EXPECT_NE(ascii_cache_query.cache_key, fullwidth_cache_query.cache_key);

  auto ascii_output = ExecuteFullPipeline(ascii_query, params);
  ASSERT_TRUE(ascii_output.has_value()) << (ascii_output.has_value() ? std::string{} : ascii_output.error().message());
  ASSERT_FALSE(ascii_output->cache_hit);

  // If the two queries shared a cache key, this lookup would find the ASCII
  // query's entry and report a hit -- the full-width query must instead run
  // its own pipeline under its own key.
  auto fullwidth_output = ExecuteFullPipeline(fullwidth_query, params);
  ASSERT_TRUE(fullwidth_output.has_value())
      << (fullwidth_output.has_value() ? std::string{} : fullwidth_output.error().message());
  EXPECT_FALSE(fullwidth_output->cache_hit);
}

/**
 * @brief Boolean expressions that differ only in ASCII versus Unicode
 * whitespace (U+00A0) parse into the same tree and share one cache key.
 */
TEST_F(FullPipelineTest, UnicodeWhitespaceVariantsOfABooleanExpressionShareOneCacheEntry) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;

  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  auto doc = doc_store_->AddDocument("pk_catdogfox", {}, "cat dog or fox nearby");
  ASSERT_TRUE(doc.has_value());
  index_->AddDocument(*doc, "cat dog or fox nearby");

  auto params = MakeParams();
  params.cache_manager = &cache_manager;

  // All-ASCII: OR binds at top level -- OR(AND(cat, dog), fox).
  query::Query grouped_query;
  grouped_query.type = query::QueryType::SEARCH;
  grouped_query.table = "test";
  grouped_query.search_text = "cat AND dog OR fox";
  grouped_query.limit = 100;

  // U+00A0 (non-breaking space, UTF-8 C2 A0) is a recognized separator
  // (the tokenizer treats Unicode whitespace as a separator), so it splits
  // "dog" and "OR" exactly like an ASCII space -- the identical tree, and
  // therefore the identical cache key, not a different one.
  query::Query spaced_query = grouped_query;
  spaced_query.search_text = "cat AND dog\xC2\xA0OR fox";

  const query::Query grouped_cache_query = BuildCanonicalCacheQuery(grouped_query, params);
  const query::Query spaced_cache_query = BuildCanonicalCacheQuery(spaced_query, params);
  ASSERT_TRUE(grouped_cache_query.cache_key.has_value());
  ASSERT_TRUE(spaced_cache_query.cache_key.has_value());
  EXPECT_EQ(grouped_cache_query.cache_key, spaced_cache_query.cache_key);

  auto grouped_output = ExecuteFullPipeline(grouped_query, params);
  ASSERT_TRUE(grouped_output.has_value())
      << (grouped_output.has_value() ? std::string{} : grouped_output.error().message());
  ASSERT_FALSE(grouped_output->cache_hit);

  // Sharing a cache key means this lookup finds the grouped query's entry
  // (inserted just above) and reports a hit instead of running its own
  // pipeline.
  auto spaced_output = ExecuteFullPipeline(spaced_query, params);
  ASSERT_TRUE(spaced_output.has_value()) << (spaced_output.has_value() ? std::string{}
                                                                       : spaced_output.error().message());
  EXPECT_TRUE(spaced_output->cache_hit);
}

// The key is built from what executes (search_text), not from the parser's
// quoting syntax: index normalization folds U+FF02 to '"' and U+FF3C to '\\',
// which would otherwise make plain text indistinguishable from a quoted token.
TEST_F(FullPipelineTest, FullWidthQuoteTextAndQuotedTokenGetDistinctCacheKeys) {
  query::QueryParser parser;
  auto quoted = parser.Parse("SEARCH test \"x\"");
  auto fullwidth = parser.Parse("SEARCH test \xEF\xBC\x82x\xEF\xBC\x82");
  ASSERT_TRUE(quoted) << quoted.error().message();
  ASSERT_TRUE(fullwidth) << fullwidth.error().message();

  auto params = MakeParams();
  const query::Query quoted_cache_query = BuildCanonicalCacheQuery(*quoted, params);
  const query::Query fullwidth_cache_query = BuildCanonicalCacheQuery(*fullwidth, params);
  ASSERT_TRUE(quoted_cache_query.cache_key.has_value());
  ASSERT_TRUE(fullwidth_cache_query.cache_key.has_value());
  EXPECT_NE(quoted_cache_query.cache_key, fullwidth_cache_query.cache_key);
  EXPECT_NE(quoted_cache_query.cache_key_discriminator, fullwidth_cache_query.cache_key_discriminator);
}

TEST_F(FullPipelineTest, FullWidthBackslashTextAndEscapedQuoteTokenGetDistinctCacheKeys) {
  query::QueryParser parser;
  // Quoted token a"b, versus the unquoted full-width spelling of its quoted form.
  auto quoted = parser.Parse("SEARCH test \"a\\\"b\"");
  auto fullwidth = parser.Parse(
      "SEARCH test \xEF\xBC\x82"
      "a\xEF\xBC\xBC\xEF\xBC\x82"
      "b\xEF\xBC\x82");
  ASSERT_TRUE(quoted) << quoted.error().message();
  ASSERT_TRUE(fullwidth) << fullwidth.error().message();
  ASSERT_EQ(quoted->search_text, "a\"b");

  auto params = MakeParams();
  const query::Query quoted_cache_query = BuildCanonicalCacheQuery(*quoted, params);
  const query::Query fullwidth_cache_query = BuildCanonicalCacheQuery(*fullwidth, params);
  ASSERT_TRUE(quoted_cache_query.cache_key.has_value());
  ASSERT_TRUE(fullwidth_cache_query.cache_key.has_value());
  EXPECT_NE(quoted_cache_query.cache_key, fullwidth_cache_query.cache_key);
}

TEST_F(FullPipelineTest, QuotingAKeywordInABooleanExpressionGetsADistinctCacheEntry) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;

  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  auto doc = doc_store_->AddDocument("pk_catdogorfox", {}, "cat dog or fox nearby");
  ASSERT_TRUE(doc.has_value());
  index_->AddDocument(*doc, "cat dog or fox nearby");

  auto params = MakeParams();
  params.cache_manager = &cache_manager;

  // OR binds at top level -- OR(AND(cat, dog), fox).
  query::Query grouped_query;
  grouped_query.type = query::QueryType::SEARCH;
  grouped_query.table = "test";
  grouped_query.search_text = "cat AND dog OR fox";
  grouped_query.limit = 100;

  // Quoting "OR" makes it a literal term rather than a keyword (Tokenizer
  // always emits a quoted string as TokenType::TERM), so this is a flat
  // implicit AND over four terms instead -- a genuinely different tree,
  // not just different whitespace.
  query::Query quoted_query = grouped_query;
  quoted_query.search_text = "cat AND dog \"OR\" fox";

  const query::Query grouped_cache_query = BuildCanonicalCacheQuery(grouped_query, params);
  const query::Query quoted_cache_query = BuildCanonicalCacheQuery(quoted_query, params);
  ASSERT_TRUE(grouped_cache_query.cache_key.has_value());
  ASSERT_TRUE(quoted_cache_query.cache_key.has_value());
  EXPECT_NE(grouped_cache_query.cache_key, quoted_cache_query.cache_key);

  auto grouped_output = ExecuteFullPipeline(grouped_query, params);
  ASSERT_TRUE(grouped_output.has_value())
      << (grouped_output.has_value() ? std::string{} : grouped_output.error().message());
  ASSERT_FALSE(grouped_output->cache_hit);

  // If the two queries shared a cache key, this lookup would find the
  // grouped query's entry (inserted just above) and report a hit -- the
  // quoted query must instead run its own pipeline under its own key.
  auto quoted_output = ExecuteFullPipeline(quoted_query, params);
  ASSERT_TRUE(quoted_output.has_value()) << (quoted_output.has_value() ? std::string{}
                                                                       : quoted_output.error().message());
  EXPECT_FALSE(quoted_output->cache_hit);
}

/**
 * @brief A term shorter than the n-gram size is cached, not rescanned each time
 *
 * Such a term produces no n-grams and is answered by a linear substring scan of
 * every stored text. Refusing to cache it made every repeat of the same short
 * query rescan the whole corpus. The entry is registered for invalidation on any
 * text change, so a later document containing the term must still evict it.
 */
TEST_F(FullPipelineTest, ShortTermSubstringFallbackIsCachedAndInvalidatedOnTextChange) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;

  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  auto short_doc = doc_store_->AddDocument("pk_short_cache", {}, "marker x");
  ASSERT_TRUE(short_doc.has_value());
  index_->AddDocument(*short_doc, "marker x");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "x";
  query.limit = 100;

  auto params = MakeParams();
  params.cache_manager = &cache_manager;
  const query::Query cache_query = BuildCanonicalCacheQuery(query, params);

  auto first = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(first.has_value()) << (first.has_value() ? std::string{} : first.error().message());
  ASSERT_FALSE(first->cache_hit);
  ASSERT_FALSE(first->empty_term_detected);
  ASSERT_NE(std::find(first->results.begin(), first->results.end(), *short_doc), first->results.end());

  ASSERT_TRUE(cache_manager.Lookup(cache_query).has_value())
      << "a short-term query must be cached instead of rescanning every text";

  auto second = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(second.has_value()) << (second.has_value() ? std::string{} : second.error().message());
  EXPECT_TRUE(second->cache_hit);
  EXPECT_EQ(second->results, first->results);

  // Any text change in the table must evict the entry, since it cannot be
  // reached through n-gram invalidation.
  cache_manager.Invalidate("test", "", "another x document");
  for (int i = 0; i < 50 && cache_manager.Lookup(cache_query).has_value(); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  EXPECT_FALSE(cache_manager.Lookup(cache_query).has_value());
}

/**
 * @brief A term whose n-grams exist but carry no postings is still not cached
 *
 * Its posting list may be populated by the next document, and the entry would
 * mask that result until an n-gram invalidation it never registered arrives.
 */
TEST_F(FullPipelineTest, TermWithEmptyNgramPostingsIsStillNotCached) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;

  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "zzqqwx";
  query.limit = 100;

  auto params = MakeParams();
  params.cache_manager = &cache_manager;
  const query::Query cache_query = BuildCanonicalCacheQuery(query, params);

  auto output = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_TRUE(output->results.empty());
  EXPECT_FALSE(cache_manager.Lookup(cache_query).has_value());
}

// =============================================================================
// FullPipelineOutput::cache_hit and cache_miss_reason tests
// =============================================================================
// debug_info.cache_info.status is populated only when conn_ctx.debug_mode ==
// true, so SearchHandler cannot rely on it to detect cache hits.
// cache_hit (and cache_miss_reason) must be set on FullPipelineOutput
// regardless of debug mode.
// =============================================================================

class FullPipelineCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    index_ = std::make_unique<index::Index>(2);
    doc_store_ = std::make_unique<storage::DocumentStore>();

    auto d1 = doc_store_->AddDocument("pk1", {}, "machine learning basics");
    auto d2 = doc_store_->AddDocument("pk2", {}, "deep learning techniques");
    ASSERT_TRUE(d1.has_value());
    ASSERT_TRUE(d2.has_value());

    index_->AddDocument(*d1, "machine learning basics");
    index_->AddDocument(*d2, "deep learning techniques");

    config::CacheConfig cache_config;
    cache_config.enabled = true;
    cache_config.max_memory_bytes = 10 * 1024 * 1024;
    cache_config.min_query_cost_ms = 0.0;  // Cache everything regardless of cost

    cache::NgramConfigMap ngram_configs;
    ngram_configs["test"] =
        cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};

    cache_manager_ = std::make_unique<cache::CacheManager>(cache_config, std::move(ngram_configs));
  }

  FullPipelineParams MakeParams() {
    FullPipelineParams params;
    params.current_index = index_.get();
    params.current_doc_store = doc_store_.get();
    params.cache_manager = cache_manager_.get();
    params.ngram_size = 2;
    params.kanji_ngram_size = 0;
    params.cross_boundary_ngrams = false;
    params.filter_threshold = 1000;
    params.primary_key_column = "id";
    return params;
  }

  std::unique_ptr<index::Index> index_;
  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::unique_ptr<cache::CacheManager> cache_manager_;
};

TEST_F(FullPipelineCacheTest, CacheHitFlagSetRegardlessOfDebugMode) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();

  // First run: cache miss, populates the cache.
  auto first_output = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(first_output.has_value());
  EXPECT_FALSE(first_output->cache_hit);
  EXPECT_EQ(first_output->cache_miss_reason, CacheMissReason::kNotFound);

  // Second run with the same query: must report cache_hit = true on the
  // FullPipelineOutput itself, independent of any debug-mode flag (debug mode
  // is not exercised here).
  auto second_output = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(second_output.has_value());
  EXPECT_TRUE(second_output->cache_hit);
  EXPECT_EQ(second_output->cache_miss_reason, CacheMissReason::kHit);
  EXPECT_EQ(second_output->path_taken, PipelinePath::CACHE_HIT);
  EXPECT_EQ(second_output->results, first_output->results);
  EXPECT_TRUE(second_output->term_infos.empty());
}

TEST_F(FullPipelineCacheTest, ExecutionSignificantWhitespaceDoesNotShareCacheEntries) {
  const auto single_space_doc = doc_store_->AddDocument("pk_single_space", {}, "hello world");
  const auto repeated_space_doc = doc_store_->AddDocument("pk_repeated_space", {}, "hello   world");
  ASSERT_TRUE(single_space_doc.has_value());
  ASSERT_TRUE(repeated_space_doc.has_value());
  index_->AddDocument(*single_space_doc, "hello world");
  index_->AddDocument(*repeated_space_doc, "hello   world");

  config::Config config;
  config.memory.verify_text = "all";
  auto params = MakeParams();
  params.full_config = &config;

  query::Query single_space;
  single_space.type = query::QueryType::SEARCH;
  single_space.table = "test";
  single_space.search_text = "hello world";
  single_space.limit = 100;
  auto repeated_space = single_space;
  repeated_space.search_text = "hello   world";

  const auto first = ExecuteFullPipeline(single_space, params);
  ASSERT_TRUE(first.has_value()) << (first ? "" : first.error().message());
  EXPECT_FALSE(first->cache_hit);
  EXPECT_EQ(first->results, (std::vector<storage::DocId>{*single_space_doc}));

  const auto second = ExecuteFullPipeline(repeated_space, params);
  ASSERT_TRUE(second.has_value()) << (second ? "" : second.error().message());
  EXPECT_FALSE(second->cache_hit);
  EXPECT_EQ(second->results, (std::vector<storage::DocId>{*repeated_space_doc}));

  const auto repeated_hit = ExecuteFullPipeline(repeated_space, params);
  ASSERT_TRUE(repeated_hit.has_value()) << (repeated_hit ? "" : repeated_hit.error().message());
  EXPECT_TRUE(repeated_hit->cache_hit);
  EXPECT_EQ(repeated_hit->results, second->results);
}

TEST_F(FullPipelineCacheTest, BooleanCacheHitPreservesPositiveHighlightTerms) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning NOT (deep OR machine)";
  query.search_expression = query.search_text;
  query.limit = 100;

  auto params = MakeParams();
  auto miss = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(miss.has_value()) << (miss ? "" : miss.error().message());
  ASSERT_FALSE(miss->cache_hit);

  auto hit = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(hit.has_value()) << (hit ? "" : hit.error().message());
  ASSERT_TRUE(hit->cache_hit);
  EXPECT_EQ(hit->all_search_terms, miss->all_search_terms);
  EXPECT_EQ(hit->all_search_terms, (std::vector<std::string>{"learning"}));
  EXPECT_TRUE(hit->term_infos.empty());

  const auto miss_highlight_terms = BuildHighlightTerms(miss->all_search_terms, index_.get(), nullptr);
  const auto hit_highlight_terms = BuildHighlightTerms(hit->all_search_terms, index_.get(), nullptr);
  EXPECT_EQ(hit_highlight_terms, miss_highlight_terms);
  EXPECT_EQ(hit_highlight_terms, (std::vector<std::string>{"learning"}));
}

TEST_F(FullPipelineCacheTest, CanonicalCacheKeyOverridesParserPrecomputedKey) {
  query::Query first_query;
  first_query.type = query::QueryType::SEARCH;
  first_query.table = "test";
  first_query.search_text = "LEARNING";
  first_query.limit = 100;
  auto stale_key = cache::CacheKeyGenerator::Generate("parser-default-stale-key");
  first_query.cache_key = std::make_pair(stale_key.hash_high, stale_key.hash_low);

  query::Query second_query;
  second_query.type = query::QueryType::SEARCH;
  second_query.table = "test";
  second_query.search_text = "learning";
  second_query.limit = 100;

  auto params = MakeParams();

  auto first_output = ExecuteFullPipeline(first_query, params);
  ASSERT_TRUE(first_output.has_value());
  EXPECT_FALSE(first_output->cache_hit);
  ASSERT_FALSE(first_output->results.empty());

  auto second_output = ExecuteFullPipeline(second_query, params);
  ASSERT_TRUE(second_output.has_value());
  EXPECT_TRUE(second_output->cache_hit);
  EXPECT_EQ(second_output->results, first_output->results);
}

TEST_F(FullPipelineCacheTest, SortClauseDoesNotPartitionCacheEntries) {
  query::Query asc_query;
  asc_query.type = query::QueryType::SEARCH;
  asc_query.table = "test";
  asc_query.search_text = "learning";
  asc_query.order_by = query::OrderByClause{"created_at", query::SortOrder::ASC};
  asc_query.limit = 100;

  query::Query desc_query = asc_query;
  desc_query.order_by = query::OrderByClause{"created_at", query::SortOrder::DESC};

  auto params = MakeParams();

  auto first_output = ExecuteFullPipeline(asc_query, params);
  ASSERT_TRUE(first_output.has_value());
  EXPECT_FALSE(first_output->cache_hit);

  auto second_output = ExecuteFullPipeline(desc_query, params);
  ASSERT_TRUE(second_output.has_value());
  EXPECT_TRUE(second_output->cache_hit);
  EXPECT_EQ(second_output->cache_miss_reason, CacheMissReason::kHit);
  EXPECT_EQ(second_output->results, first_output->results);
}

TEST_F(FullPipelineCacheTest, CacheMissReasonNotFoundForUnknownQuery) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "completelynovelterm";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(output.has_value());
  EXPECT_FALSE(output->cache_hit);
  EXPECT_EQ(output->cache_miss_reason, CacheMissReason::kNotFound);
}

TEST_F(FullPipelineCacheTest, FacetReusesSearchDocIdCacheEntry) {
  query::Query search;
  search.type = query::QueryType::SEARCH;
  search.table = "test";
  search.search_text = "learning";
  search.limit = 100;

  auto params = MakeParams();
  auto first = ExecuteFullPipeline(search, params);
  ASSERT_TRUE(first.has_value());
  ASSERT_FALSE(first->cache_hit);

  query::Query facet = search;
  facet.type = query::QueryType::FACET;
  facet.facet_column = "category";
  auto second = ExecuteFullPipeline(facet, params);
  ASSERT_TRUE(second.has_value());
  EXPECT_TRUE(second->cache_hit);
  EXPECT_EQ(second->cache_miss_reason, CacheMissReason::kHit);
  EXPECT_EQ(second->results, first->results);
}

TEST_F(FullPipelineCacheTest, CacheMissReasonDisabledWhenCacheManagerNull) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  params.cache_manager = nullptr;
  auto output = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(output.has_value());
  EXPECT_FALSE(output->cache_hit);
  EXPECT_EQ(output->cache_miss_reason, CacheMissReason::kDisabled);
}

TEST_F(FullPipelineCacheTest, CanonicalCacheKeyIsReturnedForMissAndHit) {
  query::Query uppercase;
  uppercase.type = query::QueryType::SEARCH;
  uppercase.table = "test";
  uppercase.search_text = "LEARNING";
  uppercase.limit = 100;

  auto params = MakeParams();
  const auto canonical = BuildCanonicalCacheQuery(uppercase, params);
  ASSERT_TRUE(canonical.cache_key.has_value());

  const auto miss = ExecuteFullPipeline(uppercase, params);
  ASSERT_TRUE(miss.has_value()) << (miss ? "" : miss.error().message());
  EXPECT_FALSE(miss->cache_hit);
  EXPECT_EQ(miss->canonical_cache_key, canonical.cache_key);

  query::Query normalized = uppercase;
  normalized.search_text = "learning";
  const auto hit = ExecuteFullPipeline(normalized, params);
  ASSERT_TRUE(hit.has_value()) << (hit ? "" : hit.error().message());
  EXPECT_TRUE(hit->cache_hit);
  EXPECT_EQ(hit->canonical_cache_key, canonical.cache_key);

  query::Query different = normalized;
  different.search_text = "machine";
  const auto different_output = ExecuteFullPipeline(different, params);
  ASSERT_TRUE(different_output.has_value()) << (different_output ? "" : different_output.error().message());
  ASSERT_TRUE(different_output->canonical_cache_key.has_value());
  EXPECT_NE(different_output->canonical_cache_key, canonical.cache_key);
}

TEST_F(FullPipelineCacheTest, PendingAdmissionIsUsedForBooleanFuzzyAndSynonymPaths) {
  auto params = MakeParams();

  query::Query boolean_query;
  boolean_query.type = query::QueryType::SEARCH;
  boolean_query.table = "test";
  boolean_query.search_text = "learning AND machine";
  boolean_query.search_expression = boolean_query.search_text;
  boolean_query.limit = 100;
  auto boolean_miss = ExecuteFullPipeline(boolean_query, params);
  ASSERT_TRUE(boolean_miss.has_value()) << (boolean_miss ? "" : boolean_miss.error().message());
  ASSERT_FALSE(boolean_miss->results.empty());
  auto boolean_hit = ExecuteFullPipeline(boolean_query, params);
  ASSERT_TRUE(boolean_hit.has_value()) << (boolean_hit ? "" : boolean_hit.error().message());
  EXPECT_TRUE(boolean_hit->cache_hit);

  query::Query fuzzy_query;
  fuzzy_query.type = query::QueryType::SEARCH;
  fuzzy_query.table = "test";
  fuzzy_query.search_text = "machin";
  fuzzy_query.fuzzy_max_distance = 1;
  fuzzy_query.limit = 100;
  auto fuzzy_miss = ExecuteFullPipeline(fuzzy_query, params);
  ASSERT_TRUE(fuzzy_miss.has_value()) << (fuzzy_miss ? "" : fuzzy_miss.error().message());
  ASSERT_FALSE(fuzzy_miss->results.empty());
  auto fuzzy_hit = ExecuteFullPipeline(fuzzy_query, params);
  ASSERT_TRUE(fuzzy_hit.has_value()) << (fuzzy_hit ? "" : fuzzy_hit.error().message());
  EXPECT_TRUE(fuzzy_hit->cache_hit);

  auto synonyms = MakeSynonymDictionary({{"machine", "automobile"}});
  ASSERT_NE(synonyms, nullptr);
  params.synonym_dict = synonyms.get();
  const auto automobile_doc = doc_store_->AddDocument("pk_synonym_automobile", {}, "automobile transport");
  ASSERT_TRUE(automobile_doc.has_value());
  index_->AddDocument(*automobile_doc, "automobile transport");
  query::Query synonym_query;
  synonym_query.type = query::QueryType::SEARCH;
  synonym_query.table = "test";
  synonym_query.search_text = "machine";
  synonym_query.limit = 100;
  auto synonym_miss = ExecuteFullPipeline(synonym_query, params);
  ASSERT_TRUE(synonym_miss.has_value()) << (synonym_miss ? "" : synonym_miss.error().message());
  ASSERT_FALSE(synonym_miss->results.empty());
  auto synonym_hit = ExecuteFullPipeline(synonym_query, params);
  ASSERT_TRUE(synonym_hit.has_value()) << (synonym_hit ? "" : synonym_hit.error().message());
  EXPECT_TRUE(synonym_hit->cache_hit);
}

/**
 * @brief An n-gram without postings does not keep a matched result out of the cache
 *
 * A misspelled FUZZY term, a synonym absent from the corpus and an unmatched OR
 * branch all carry one. The document that later populates the posting list must
 * evict the entry and appear in the next answer.
 */
TEST_F(FullPipelineCacheTest, EmptyPostingOfAMatchedQueryIsCachedUntilADocumentPopulatesIt) {
  const auto synonyms = MakeSynonymDictionary({{"machine", "automobile"}});
  ASSERT_NE(synonyms, nullptr);

  query::Query fuzzy;
  fuzzy.search_text = "machinq";
  fuzzy.fuzzy_max_distance = 1;
  query::Query synonym;
  synonym.search_text = "machine";
  query::Query boolean;
  boolean.search_text = "machine OR zzqqwx";

  // Each case names the text that introduces the n-grams its query found no postings for.
  for (auto& [new_text, query, dictionary] :
       std::vector<std::tuple<std::string, query::Query, const query::SynonymDictionary*>>{
           {"machinq", fuzzy, nullptr}, {"automobile", synonym, synonyms.get()}, {"zzqqwx", boolean, nullptr}}) {
    SCOPED_TRACE(new_text);
    query.type = query::QueryType::SEARCH;
    query.table = "test";
    query.limit = 100;
    auto params = MakeParams();
    params.synonym_dict = dictionary;

    const auto miss = ExecuteFullPipeline(query, params);
    ASSERT_TRUE(miss.has_value()) << (miss ? "" : miss.error().message());
    ASSERT_FALSE(miss->results.empty());
    const auto hit = ExecuteFullPipeline(query, params);
    ASSERT_TRUE(hit.has_value()) << (hit ? "" : hit.error().message());
    EXPECT_TRUE(hit->cache_hit);
    EXPECT_EQ(hit->results, miss->results);

    const auto new_doc = doc_store_->AddDocument("pk_" + new_text, {}, new_text);
    ASSERT_TRUE(new_doc.has_value());
    index_->AddDocument(*new_doc, new_text);
    cache_manager_->Invalidate("test", "", new_text);

    const auto after_change = ExecuteFullPipeline(query, params);
    ASSERT_TRUE(after_change.has_value()) << (after_change ? "" : after_change.error().message());
    EXPECT_FALSE(after_change->cache_hit);
    auto expected = miss->results;
    expected.push_back(*new_doc);
    EXPECT_EQ(after_change->results, expected);
  }
}

TEST_F(FullPipelineCacheTest, EmptyPostingEarlyExitCancelsPendingRegistration) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "unlistedterm";
  query.limit = 100;

  const auto output = ExecuteFullPipeline(query, MakeParams());
  ASSERT_TRUE(output.has_value()) << (output ? "" : output.error().message());
  EXPECT_TRUE(output->empty_term_detected);
  EXPECT_TRUE(output->results.empty());
  EXPECT_EQ(cache_manager_->GetTrackedInvalidationEntries(), 0U);
  EXPECT_EQ(cache_manager_->GetStatistics().invalidation_index_memory_bytes, 0U);
}

TEST_F(FullPipelineCacheTest, CacheClearRemovesPromotedPipelineAdmission) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  const auto first = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(first.has_value()) << (first ? "" : first.error().message());
  ASSERT_FALSE(first->results.empty());
  ASSERT_EQ(cache_manager_->GetTrackedInvalidationEntries(), 1U);

  cache_manager_->Clear();
  EXPECT_EQ(cache_manager_->GetTrackedInvalidationEntries(), 0U);
  const auto after_clear = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(after_clear.has_value()) << (after_clear ? "" : after_clear.error().message());
  EXPECT_FALSE(after_clear->cache_hit);
  EXPECT_EQ(after_clear->results, first->results);
  EXPECT_EQ(cache_manager_->GetTrackedInvalidationEntries(), 1U);
}

TEST_F(FullPipelineCacheTest, PendingBudgetRejectionDoesNotFallBackToUnguardedInsert) {
  config::CacheConfig tiny_cache_config;
  tiny_cache_config.enabled = true;
  tiny_cache_config.max_memory_bytes = 1;
  tiny_cache_config.min_query_cost_ms = 0.0;
  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/0, /*cross_boundary_ngrams=*/false};
  cache::CacheManager tiny_cache(tiny_cache_config, std::move(ngram_configs));

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;
  auto params = MakeParams();
  params.cache_manager = &tiny_cache;

  const auto first = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(first.has_value()) << (first ? "" : first.error().message());
  ASSERT_FALSE(first->results.empty());
  EXPECT_FALSE(first->cache_hit);
  const auto second = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(second.has_value()) << (second ? "" : second.error().message());
  EXPECT_FALSE(second->cache_hit);
  EXPECT_EQ(second->results, first->results);
  EXPECT_EQ(tiny_cache.GetStatistics().rejection_memory_budget, 2U);
  EXPECT_EQ(tiny_cache.GetTrackedInvalidationEntries(), 0U);
  EXPECT_EQ(tiny_cache.GetStatistics().invalidation_index_memory_bytes, 0U);
}

TEST_F(FullPipelineCacheTest, CacheMissReasonStaleVsNotFound) {
  // 1) Unknown key -> kNotFound directly via TryCacheLookup.
  {
    query::Query unknown;
    unknown.type = query::QueryType::SEARCH;
    unknown.table = "test";
    unknown.search_text = "uniquenotcached";
    unknown.limit = 100;

    CacheMissReason reason = CacheMissReason::kHit;
    auto result = TryCacheLookup(unknown, cache_manager_.get(), doc_store_.get(), &reason);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(reason, CacheMissReason::kNotFound);
  }

  // 2) Insert -> hit -> remove a referenced document -> stale on next lookup.
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  const query::Query cache_query = BuildCanonicalCacheQuery(query, params);
  auto first = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(first.has_value());
  ASSERT_FALSE(first->results.empty());

  // Removing a doc that appears in the cached result set causes
  // GetPrimaryKeysBatch to return no primary key for that DocId, which
  // IsCacheStale flags as stale.
  doc_store_->RemoveDocument(first->results.front());

  const auto before_stale = cache_manager_->GetStatistics();
  CacheMissReason reason = CacheMissReason::kHit;
  auto stale_result = TryCacheLookup(cache_query, cache_manager_.get(), doc_store_.get(), &reason);
  EXPECT_FALSE(stale_result.has_value());
  EXPECT_EQ(reason, CacheMissReason::kStale);

  // The stale lookup is one invalidated miss, matching the reported reason.
  const auto after_stale = cache_manager_->GetStatistics();
  EXPECT_EQ(after_stale.cache_hits, before_stale.cache_hits);
  EXPECT_EQ(after_stale.cache_misses, before_stale.cache_misses + 1);
  EXPECT_EQ(after_stale.cache_misses_invalidated, before_stale.cache_misses_invalidated + 1);
  EXPECT_DOUBLE_EQ(after_stale.total_query_saved_time_ms, before_stale.total_query_saved_time_ms);

  // Staleness detection must remove the resident key. Otherwise the next
  // completed search cannot be cached because QueryCache sees a duplicate.
  EXPECT_FALSE(cache_manager_->Lookup(cache_query).has_value());
  EXPECT_TRUE(mygramdb::testing::InsertCacheEntry(*cache_manager_, cache_query, {999}, {"learning"}, 1.0, 2, 0, false));
}

// An entry a data change marked invalidated is reported as invalidated, the
// same reason the miss statistics record for it.
TEST_F(FullPipelineCacheTest, CacheMissReasonInvalidatedForAnEntryMarkedByADataChange) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 10 * 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;
  // Keep the deferred erase from racing the lookup below.
  cache_config.invalidation.batch_size = 1000;
  cache_config.invalidation.max_delay_ms = 60000;
  // Configuration resolves kanji_ngram_size 0 to ngram_size before the cache
  // sees it, and n-gram invalidation extracts nothing for an unresolved 0.
  cache::NgramConfigMap ngram_configs;
  ngram_configs["test"] = cache::NgramConfig{/*ngram_size=*/2, /*kanji_ngram_size=*/2, /*cross_boundary_ngrams=*/false};
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  params.cache_manager = &cache_manager;
  params.kanji_ngram_size = 2;
  const query::Query cache_query = BuildCanonicalCacheQuery(query, params);
  auto first = ExecuteFullPipeline(query, params);
  ASSERT_TRUE(first.has_value());
  ASSERT_FALSE(first->results.empty());

  cache_manager.Invalidate("test", "", "more learning material");

  CacheMissReason reason = CacheMissReason::kHit;
  EXPECT_FALSE(TryCacheLookup(cache_query, &cache_manager, doc_store_.get(), &reason).has_value());
  EXPECT_EQ(reason, CacheMissReason::kInvalidated);
  EXPECT_EQ(cache_manager.GetStatistics().cache_misses_invalidated, 1U);
}

}  // namespace mygramdb::server::search_pipeline
