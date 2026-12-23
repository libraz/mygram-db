/**
 * @file search_pipeline.h
 * @brief Shared search pipeline - stateless functions for search execution
 *
 * Provides the core search logic (n-gram generation, intersection, NOT filter,
 * filter application, verify_text post-filter, cache insertion) as free functions
 * shared between the TCP SearchHandler and HTTP server.
 */

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "index/index.h"
#include "query/query_parser.h"
#include "storage/document_store.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/roaring_bitmap_ptr.h"

// Forward declarations
namespace mygramdb::cache {
class CacheManager;
}  // namespace mygramdb::cache
namespace mygramdb::config {
struct Config;
}  // namespace mygramdb::config
namespace mygramdb::query {
class SynonymDictionary;
}  // namespace mygramdb::query

namespace mygramdb::server {
struct BM25Stats;
}  // namespace mygramdb::server

namespace mygramdb::server {

/// @brief Term information with n-grams, posting estimate, and term-level document frequency
struct SearchTermInfo {
  std::vector<std::string> ngrams;
  size_t estimated_size;
  uint64_t term_doc_freq = 0;
  std::string normalized_term;
  bool term_doc_freq_computed = false;
  /// True for NOT-term infos appended solely for cache-invalidation registration.
  /// A NOT term legitimately has an empty posting list (nothing currently
  /// matches it), so it must be excluded from empty-posting caching guards
  /// while its n-grams are still registered for future invalidation.
  bool is_not_term = false;
  /// Documents containing a term too short for n-grams, kept when its frequency was counted so that
  /// the search does not scan the texts again.
  std::shared_ptr<const std::vector<storage::DocId>> scanned_docs = nullptr;
};

/// @brief Result of search pipeline execution (before pagination)
struct SearchPipelineResult {
  std::vector<storage::DocId> results;  ///< Full results before pagination
  bool empty_term_detected = false;     ///< True if any search term has zero matching docs
  size_t total_candidates = 0;          ///< Candidates produced by the first positive search operation
  size_t after_intersection = 0;        ///< Candidates after all positive terms were intersected
  size_t after_not = 0;                 ///< Candidates after explicit NOT terms
  size_t after_filters = 0;             ///< Candidates after column filters
};

/// @brief Shared search pipeline - stateless functions for search execution
namespace search_pipeline {

/// @brief Reason a cache lookup did not return a hit (or that one did).
///
/// Surfaced on FullPipelineOutput so callers (debug logging, metrics) can
/// distinguish disabled-cache from genuine misses without inspecting cache
/// internals or the debug-only CacheDebugInfo struct.
enum class CacheMissReason : std::uint8_t {
  kHit,                 ///< Cache returned a fresh entry (cache_hit == true)
  kNotFound,            ///< Cache lookup found no entry for this query
  kStale,               ///< Cache entry existed but failed the staleness check
  kInvalidated,         ///< Cache entry was already invalidated by a data change
  kDisabled,            ///< Cache manager was nullptr or disabled
  kCostBelowThreshold,  ///< Reserved: query cost did not meet the cache threshold
};

/// @brief Generate n-grams for search terms and estimate result sizes
///
/// For each search term, normalizes text, generates n-grams (hybrid or fixed),
/// deduplicates them, and estimates the result size from the smallest posting list.
///
/// @param search_terms Search terms to process
/// @param current_index Index to use for estimation and normalization settings
/// @param ngram_size N-gram size for ASCII/alphanumeric characters
/// @param kanji_ngram_size N-gram size for CJK characters
/// @param cross_boundary_ngrams Generate n-grams spanning CJK/non-CJK boundaries
/// @return Vector of term information with n-grams and size estimates
std::vector<SearchTermInfo> GenerateTermInfos(const std::vector<std::string>& search_terms, index::Index* current_index,
                                              int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams,
                                              bool compute_term_doc_freq = false,
                                              const storage::DocumentStore* current_doc_store = nullptr);

/// @brief Merge already-sorted per-term n-gram lists into one sorted unique list for cache invalidation.
std::vector<std::string> MergeSortedTermNgramsForCache(const std::vector<SearchTermInfo>& term_infos);

/// @brief Execute the core search pipeline: intersection, NOT filter, filter application, verify_text
///
/// Performs the full search execution:
/// 1. Intersects posting lists for all search terms (AND semantics)
/// 2. Removes documents matching NOT terms
/// 3. Applies filter conditions (bitmap fast path when possible)
/// 4. Applies verify_text post-filter to eliminate n-gram false positives
///
/// @param query Parsed query with NOT terms and filters
/// @param term_infos Pre-generated term information (should be sorted by estimated_size)
/// @param all_search_terms All search terms (main + AND) for verify_text post-filter
/// @param current_index Index for search operations
/// @param current_doc_store Document store for filter evaluation
/// @param full_config Application config (for verify_text setting; may be nullptr)
/// @param ngram_size N-gram size for ASCII/alphanumeric characters
/// @param kanji_ngram_size N-gram size for CJK characters
/// @param cross_boundary Cross-boundary n-gram setting
/// @param filter_threshold Candidate count at or below which FilterByNgrams is used
/// @return Pipeline result with matching DocIDs
SearchPipelineResult Execute(const query::Query& query, const std::vector<SearchTermInfo>& term_infos,
                             const std::vector<std::string>& all_search_terms, index::Index* current_index,
                             storage::DocumentStore* current_doc_store, const config::Config* full_config,
                             int ngram_size, int kanji_ngram_size, bool cross_boundary, size_t filter_threshold);

/// @brief Apply NOT filter to results
///
/// Generates n-grams for each NOT term and removes matching documents
/// from the result set using SearchNot.
///
/// @param results Current result set
/// @param not_terms Terms to exclude
/// @param current_index Index for NOT search
/// @param current_doc_store Document store for too-short substring fallback
/// @param ngram_size N-gram size for ASCII/alphanumeric characters
/// @param kanji_ngram_size N-gram size for CJK characters
/// @param cross_boundary_ngrams Generate n-grams spanning CJK/non-CJK boundaries
/// @param synonym_dict Dictionary expanding each NOT term, or nullptr
/// @param precomputed_infos Already generated term metadata, or nullptr
/// @param verify_exclusions Confirm each exclusion against the document's
///        stored normalized text before removing it, as required by the
///        configured verification policy
/// @return Filtered results with NOT-matching documents removed
std::vector<storage::DocId> ApplyNotFilter(
    const std::vector<storage::DocId>& results, const std::vector<std::string>& not_terms, index::Index* current_index,
    storage::DocumentStore* current_doc_store, int ngram_size, int kanji_ngram_size, bool cross_boundary_ngrams,
    const query::SynonymDictionary* synonym_dict = nullptr,
    const std::unordered_map<std::string, SearchTermInfo>* precomputed_infos = nullptr, bool verify_exclusions = false);

/// Below this many candidates left after the non-range conditions, ordering conditions are evaluated
/// per document. 4096 is the Roaring array-container limit; under it, probing each survivor is cheaper
/// than a range bitmap, whose cost follows the stored values in the range.
inline constexpr size_t kRangeBitmapMinCandidates = 4096;

/// @brief Apply filter conditions using the filter index's bitmaps, with a per-document fallback
///
/// Non-range conditions are answered from bitmaps first. Ordering conditions are then evaluated per
/// document when fewer than kRangeBitmapMinCandidates candidates survive, and from bitmaps otherwise.
/// An allocation failure falls back to ApplyFilters, which decides every row the same way.
///
/// @param results Current result set
/// @param filters Filter conditions to apply
/// @param doc_store Document store for filter value lookup
/// @return Filtered results matching all filter conditions
std::vector<storage::DocId> ApplyFiltersWithBitmap(const std::vector<storage::DocId>& results,
                                                   const std::vector<query::FilterCondition>& filters,
                                                   storage::DocumentStore* doc_store);

/// @brief Narrow a candidate bitmap to the rows matching every filter
///
/// Evaluated as ApplyFiltersWithBitmap evaluates its candidates; on an allocation failure the
/// remaining candidates are evaluated per document with ApplyFilters, which gives the same rows.
///
/// @param candidates Candidate set, consumed (must not be null)
/// @return The matching rows, or kInternalError when the per-document retry cannot allocate either
mygram::utils::Expected<mygram::utils::RoaringBitmapPtr, mygram::utils::Error> FilterBitmapCandidates(
    mygram::utils::RoaringBitmapPtr candidates, const std::vector<query::FilterCondition>& filters,
    storage::DocumentStore* doc_store);

/// @brief Apply filter conditions per-document (fallback path)
///
/// Evaluates each filter condition against stored document values.
/// Supports every operator; the ordering operators follow storage::FilterValueMatchesRange.
///
/// @param results Current result set
/// @param filters Filter conditions to apply
/// @param doc_store Document store for filter value lookup
/// @return Filtered results matching all filter conditions
std::vector<storage::DocId> ApplyFilters(const std::vector<storage::DocId>& results,
                                         const std::vector<query::FilterCondition>& filters,
                                         storage::DocumentStore* doc_store);

/// @brief Post-filter candidates by verifying normalized text contains all search terms
///
/// Eliminates false positives from n-gram bitmap intersection by checking
/// that each candidate document's stored normalized text actually contains
/// all normalized search terms as substrings.
///
/// Documents whose normalized text is unavailable (e.g., after snapshot restore
/// where doc_texts_ is empty) are included to avoid false negatives.
///
/// @param candidates Candidate DocIDs from bitmap intersection
/// @param normalized_terms Normalized search terms to verify
/// @param doc_store Document store with normalized text
/// @return Verified DocIDs where all terms appear as substrings
std::vector<storage::DocId> PostFilterByText(const std::vector<storage::DocId>& candidates,
                                             const std::vector<std::string>& normalized_terms,
                                             storage::DocumentStore* doc_store);

/// @brief Apply verify_text post-filter based on config settings
///
/// Checks the verify_text config setting ("off", "ascii", "all") and applies
/// PostFilterByText when appropriate.
///
/// @param results Current result set
/// @param search_terms Original (non-normalized) search terms
/// @param current_index Index (for normalization settings)
/// @param doc_store Document store with normalized text
/// @param full_config Application config (for verify_text setting; may be nullptr)
/// @return Results after verify_text filtering
std::vector<storage::DocId> ApplyVerifyTextFilter(std::vector<storage::DocId> results,
                                                  const std::vector<std::string>& search_terms,
                                                  index::Index* current_index, storage::DocumentStore* doc_store,
                                                  const config::Config* full_config);

/// @brief Result of a cache lookup attempt
struct CacheLookupResult {
  std::vector<storage::DocId> results;  ///< Cached search results
  double cache_age_ms = 0.0;            ///< Time since cache entry was created
  double cache_saved_ms = 0.0;          ///< Query time saved by cache hit
};

/// @brief Try to look up a query result from cache
///
/// Checks if cache is enabled, looks up the query, and validates staleness.
///
/// @param query Parsed query (used as cache key)
/// @param cache_manager Cache manager (may be nullptr; returns nullopt if null or disabled)
/// @param doc_store Document store for staleness check
/// @param[out] miss_reason Optional out-parameter; set to the reason on miss
///                         (kHit on success, kDisabled / kNotFound / kStale / kInvalidated
///                         on miss; a TTL-expired entry reports kNotFound).
///                         May be nullptr to ignore.
/// @return CacheLookupResult if cache hit (non-stale), std::nullopt if miss/stale/disabled
std::optional<CacheLookupResult> TryCacheLookup(const query::Query& query, cache::CacheManager* cache_manager,
                                                storage::DocumentStore* doc_store,
                                                CacheMissReason* miss_reason = nullptr);

/// @brief Check if cached results contain stale DocIds by sampling
///
/// Validates a sample of cached DocIds against the document store.
/// If any sampled document no longer exists, the cache entry is considered stale.
///
/// @param results Cached result set
/// @param doc_store Document store for existence check
/// @return true if cache contains stale DocIds
bool IsCacheStale(const std::vector<storage::DocId>& results, storage::DocumentStore* doc_store);

/// @brief Number of cached result IDs sampled by IsCacheStale (bounded for wide queries)
[[nodiscard]] size_t CacheStaleSampleSize(size_t result_count);

/// @brief Insert search results into query cache
///
/// Collects all n-grams from term_infos and inserts the query result
/// into the cache manager for future lookups.
///
/// @param cache_manager Cache manager (may be nullptr; no-op if null or disabled)
/// @param query Parsed query (used as cache key)
/// @param results Search results to cache
/// @param term_infos Term information with n-grams (for invalidation tracking)
/// @param query_time_ms Query execution time in milliseconds
/// @param ngram_size N-gram size used for this query
/// @param kanji_ngram_size Kanji n-gram size used for this query
/// @param cross_boundary Cross-boundary setting used for this query
/// @param data_version Cache data version captured after the cache miss
void InsertToCache(cache::CacheManager* cache_manager, const query::Query& query,
                   const std::vector<storage::DocId>& results, const std::vector<SearchTermInfo>& term_infos,
                   double query_time_ms, int ngram_size, int kanji_ngram_size, bool cross_boundary,
                   std::optional<uint64_t> data_version = std::nullopt, bool invalidate_on_any_text_change = false);

/// @brief A synonym group: original term + all its synonyms, each with their own n-grams
struct SynonymTermGroup {
  std::vector<SearchTermInfo> variants;       ///< N-gram info per synonym variant
  std::vector<std::string> normalized_terms;  ///< Normalized terms for verify_text
};

/// @brief Expand search terms with synonym dictionary
std::vector<SynonymTermGroup> ExpandTermsWithSynonyms(const std::vector<std::string>& search_terms,
                                                      const query::SynonymDictionary* synonym_dict,
                                                      index::Index* current_index, int ngram_size, int kanji_ngram_size,
                                                      bool cross_boundary_ngrams);

/// @brief Execute synonym-aware search pipeline with OR-within-group, AND-across-group semantics
SearchPipelineResult ExecuteWithSynonyms(const query::Query& query, const std::vector<SynonymTermGroup>& synonym_groups,
                                         index::Index* current_index, storage::DocumentStore* current_doc_store,
                                         const config::Config* full_config, int ngram_size, int kanji_ngram_size,
                                         bool cross_boundary, size_t filter_threshold,
                                         const query::SynonymDictionary* synonym_dict = nullptr);

/// @brief Synonym-aware post-filter: for each group, document must contain at least one synonym
std::vector<storage::DocId> PostFilterByTextWithSynonyms(const std::vector<storage::DocId>& candidates,
                                                         const std::vector<SynonymTermGroup>& synonym_groups,
                                                         index::Index* current_index, storage::DocumentStore* doc_store,
                                                         const config::Config* full_config);

/// @brief Execute fuzzy search pipeline: threshold-based n-gram matching + edit distance verification
///
/// For each search term, relaxes the n-gram AND requirement to a threshold:
/// threshold = max(1, |ngrams| - max_distance * ngram_size)
/// Then verifies candidates with word-level Levenshtein edit distance.
///
/// @param query Parsed query with NOT terms and filters
/// @param term_infos Pre-generated term information
/// @param all_search_terms All search terms (main + AND)
/// @param max_distance Maximum edit distance (1 or 2)
/// @param current_index Index for search operations
/// @param current_doc_store Document store for filter evaluation
/// @param full_config Application config (for verify_text setting)
/// @param ngram_size N-gram size for ASCII characters
/// @param kanji_ngram_size N-gram size for CJK characters
/// @param cross_boundary Cross-boundary n-gram setting
/// @param filter_threshold Candidate count threshold for FilterByNgrams optimization
/// @return Pipeline result with matching DocIDs
SearchPipelineResult ExecuteWithFuzzy(const query::Query& query, const std::vector<SearchTermInfo>& term_infos,
                                      const std::vector<std::string>& all_search_terms, uint32_t max_distance,
                                      index::Index* current_index, storage::DocumentStore* current_doc_store,
                                      const config::Config* full_config, int ngram_size, int kanji_ngram_size,
                                      bool cross_boundary, size_t filter_threshold);

/// @brief Post-filter candidates by edit distance (fuzzy verify_text)
///
/// For each candidate, checks if the stored normalized text contains
/// a word within edit distance of each search term.
///
/// @param candidates Candidate DocIDs
/// @param normalized_terms Normalized search terms
/// @param max_distance Maximum edit distance
/// @param doc_store Document store with normalized text
/// @return Verified DocIDs where all terms have fuzzy matches
std::vector<storage::DocId> PostFilterByFuzzyText(const std::vector<storage::DocId>& candidates,
                                                  const std::vector<std::string>& normalized_terms,
                                                  uint32_t max_distance, storage::DocumentStore* doc_store);

/// @brief Parameters for full pipeline execution
struct FullPipelineParams {
  index::Index* current_index = nullptr;
  storage::DocumentStore* current_doc_store = nullptr;
  const config::Config* full_config = nullptr;
  cache::CacheManager* cache_manager = nullptr;
  const query::SynonymDictionary* synonym_dict = nullptr;  ///< Per-table synonym dictionary (may be nullptr)
  int ngram_size = 0;
  int kanji_ngram_size = 0;
  bool cross_boundary_ngrams = false;
  size_t filter_threshold = 1000;
  const BM25Stats* bm25_stats = nullptr;  ///< BM25 corpus stats (may be nullptr)
  std::string primary_key_column = "id";  ///< Primary key column name for this table
  bool skip_cache_lookup = false;         ///< Skip cache lookup (caller already checked)
};

/// Build the canonical, table/index/semantic-aware query identity accepted by CacheManager.
query::Query BuildCanonicalCacheQuery(const query::Query& query, const FullPipelineParams& params);

/// @brief Which search path was selected during ExecuteFullPipeline
enum class PipelinePath : std::uint8_t {
  CACHE_HIT,  ///< Result came from cache; no search executed
  FUZZY,      ///< Fuzzy search path (query.fuzzy_max_distance was set)
  SYNONYM,    ///< Synonym-aware path (synonym dictionary was provided)
  REGULAR,    ///< Standard n-gram intersection path
};

/// @brief Output from full pipeline execution
struct FullPipelineOutput {
  std::vector<storage::DocId> results;        ///< Full result set (before pagination)
  std::vector<std::string> all_search_terms;  ///< All search terms (main + AND)
  std::vector<SearchTermInfo> term_infos;     ///< Term information with n-grams
  double query_time_ms = 0.0;                 ///< Query execution time in milliseconds
  // cache_hit is the authoritative non-debug-coupled cache hit signal. Do not
  // derive cache state from debug_info, which is only populated when
  // conn_ctx.debug_mode == true.
  bool cache_hit = false;                                            ///< True if results came from cache
  CacheMissReason cache_miss_reason = CacheMissReason::kDisabled;    ///< Why the cache did/did not hit
  std::optional<std::pair<uint64_t, uint64_t>> canonical_cache_key;  ///< Canonical 128-bit key considered
  double cache_age_ms = 0.0;                                         ///< Age of the cache entry (only when cache_hit)
  double cache_saved_ms = 0.0;                      ///< Time saved by the cache hit (only when cache_hit)
  bool empty_term_detected = false;                 ///< True if a search term had zero matches (early exit)
  PipelinePath path_taken = PipelinePath::REGULAR;  ///< Which search path was selected
  /// True only when the final results can be reproduced by one unfiltered Index::SearchAnd call.
  bool semantics_reproducible_by_single_term_ngram_and = false;
  size_t total_candidates = 0;
  size_t after_intersection = 0;
  size_t after_not = 0;
  size_t after_filters = 0;
  /// Matches of a query without search text; results is then empty. Null otherwise.
  mygram::utils::RoaringBitmapPtr match_set;
  /// Primary-key order exceptions consistent with match_set or results, once taken.
  mygram::utils::RoaringBitmapPtr pk_order_exceptions;
  /// Number of matches: |match_set| without search text, results.size() otherwise.
  uint64_t total_matched = 0;
};

/// @brief Metadata describing SEARCH GetTopN optimization selection.
struct TopNOptimizationResult {
  bool considered = false;       ///< The query had enough metadata to evaluate the optimization
  bool applicable = false;       ///< Query shape matched the single-term primary-key TopN path
  bool optimized = false;        ///< Results were replaced by Index::SearchAnd(..., limit, reverse)
  bool reused_existing = false;  ///< Existing full result set was intentionally reused
  bool no_results = false;       ///< Applicable but the full result set was empty
  bool reverse = true;           ///< True for descending primary-key order
  bool single_ngram = false;     ///< True when the optimized term has exactly one n-gram
  size_t total_results = 0;      ///< Full result count before any TopN replacement
};

/// @brief Apply the SEARCH GetTopN optimization shared by TCP and HTTP handlers.
///
/// On a cache hit, term_infos is always empty (ExecuteFullPipeline's
/// cache-hit branch returns before generating it), so eligibility for the
/// same slice this function applies on a miss is derived from query shape,
/// config, and synonym_dict instead -- the same inputs the miss path's own
/// fuzzy/synonym early-outs and semantics_reproducible_by_single_term_ngram_and
/// are built from. synonym_dict should be the table's dictionary exactly as
/// passed to the miss path (nullptr when none is configured); it is only
/// consulted when cache_hit is true.
TopNOptimizationResult ApplySearchTopNOptimization(
    const query::Query& query, index::Index* current_index, storage::DocumentStore* current_doc_store,
    const config::Config* full_config, const std::vector<SearchTermInfo>& term_infos,
    const std::vector<std::string>& all_search_terms, bool semantics_reproducible_by_single_term_ngram_and,
    bool cache_hit, const std::string& primary_key_column, std::vector<storage::DocId>& results,
    const query::SynonymDictionary* synonym_dict = nullptr);

/// @brief Table and configuration inputs required to order a result set by BM25 relevance.
struct RelevanceSortParams {
  index::Index* index = nullptr;
  storage::DocumentStore* doc_store = nullptr;
  const config::Config* full_config = nullptr;
  const BM25Stats* bm25_stats = nullptr;  ///< Corpus stats of the searched table (nullptr when unresolved)
  int ngram_size = 0;
  int kanji_ngram_size = 0;
  bool cross_boundary_ngrams = false;
};

/// @brief Validate a `SORT _score` request, score the results and return the ordered page.
///
/// Shared by the TCP and HTTP search handlers so that each rejection condition
/// reports the same error code whichever transport served the request. Callers
/// must have verified that the query orders by `_score`.
///
/// @param query Query carrying the `_score` order, limit and offset
/// @param results Full result set to score
/// @param all_search_terms All search terms (main + AND)
/// @param term_infos Term information; regenerated in place when document
///        frequencies are missing (a cache hit skips GenerateTermInfos)
/// @param params Table and configuration inputs required for scoring
/// @return Ordered and paginated DocIds, or the rejection describing why scoring is unavailable
mygram::utils::Expected<std::vector<storage::DocId>, mygram::utils::Error> ScoreAndSortByRelevance(
    const query::Query& query, const std::vector<storage::DocId>& results,
    const std::vector<std::string>& all_search_terms, std::vector<SearchTermInfo>& term_infos,
    const RelevanceSortParams& params);

/// @brief Order and paginate a pipeline's matches, bitmap or vector alike.
///
/// A primary-key order sorts only the exceptions among the matches
/// (ResultSorter::PrimaryKeyOrderPage). When that path cannot answer, and for
/// every other order, `SORT _score` goes to ScoreAndSortByRelevance and any
/// other sort to ResultSorter::SortAndPaginate, so both request surfaces resolve
/// a sort the same way and reject an unavailable one with the same error. Fills
/// output.pk_order_exceptions and, for a match set, output.results as needed;
/// a column sort reorders output.results in place.
mygram::utils::Expected<std::vector<storage::DocId>, mygram::utils::Error> SortAndPaginateResults(
    const query::Query& query, FullPipelineOutput& output, const RelevanceSortParams& params,
    const std::string& primary_key_column);

/// @brief Build normalized terms used by highlight generation.
std::vector<std::string> BuildHighlightTerms(const std::vector<std::string>& search_terms, index::Index* current_index,
                                             const query::SynonymDictionary* synonym_dict);

/// @brief Generate one highlight snippet per document of a result page.
///
/// Prefers the stored original text and falls back to the normalized text; a
/// document with neither yields an empty snippet. The returned vector is
/// parallel to @p page.
///
/// @param options Highlight options carried by the query
/// @param all_search_terms All search terms (main + AND)
/// @param page Ordered, paginated DocIds to highlight
/// @param index Index supplying the normalization used to align spans
/// @param doc_store Document store holding the original/normalized texts
/// @param synonym_dict Dictionary expanding the highlighted terms, or nullptr
std::vector<std::string> GenerateHighlightSnippets(const query::HighlightOptions& options,
                                                   const std::vector<std::string>& all_search_terms,
                                                   const std::vector<storage::DocId>& page, index::Index* index,
                                                   storage::DocumentStore* doc_store,
                                                   const query::SynonymDictionary* synonym_dict);

/// @brief Generate the snippets a query's HIGHLIGHT clause asks for; empty without one.
///
/// Synonyms are highlighted only where the query was expanded with them, which FUZZY is not.
///
/// @param synonym_dict The table's dictionary, or nullptr
std::vector<std::string> GenerateHighlightSnippets(const query::Query& query,
                                                   const std::vector<std::string>& all_search_terms,
                                                   const std::vector<storage::DocId>& page, index::Index* index,
                                                   storage::DocumentStore* doc_store,
                                                   const query::SynonymDictionary* synonym_dict);

/// @brief Execute the full search pipeline: cache lookup, synonym/fuzzy expansion, search, cache insert
///
/// This is the unified entry point for both TCP and HTTP search handlers.
/// Performs:
/// 1. Cache lookup (with staleness check)
/// 2. Synonym expansion (if synonym dictionary is available)
/// 3. Fuzzy search (if fuzzy_max_distance is set on the query)
/// 4. Standard n-gram search with intersection, NOT filter, column filters, verify_text
/// 5. Cache insertion
///
/// @param query Parsed query
/// @param params Pipeline parameters (index, doc_store, config, cache, etc.)
/// @return Pipeline output with results and metadata
mygram::utils::Expected<FullPipelineOutput, mygram::utils::Error> ExecuteFullPipeline(const query::Query& query,
                                                                                      const FullPipelineParams& params);

/// @brief Parameters for the shared TCP/HTTP FACET execution path.
struct FacetPipelineParams {
  FullPipelineParams search;
  std::vector<std::string> configured_filter_columns;
  /// Rechecked after the filter-index snapshot is acquired so DUMP LOAD cannot
  /// race a facet request on either transport.
  std::function<bool()> load_in_progress;
};

struct FacetPipelineOutput {
  std::vector<std::pair<std::string, uint64_t>> value_counts;
  size_t total_values = 0;
  size_t matched_documents = 0;
  double query_time_ms = 0.0;
};

/// @brief Execute FACET aggregation with identical semantics for TCP and HTTP.
mygram::utils::Expected<FacetPipelineOutput, mygram::utils::Error> ExecuteFacetPipeline(
    const query::Query& query, const FacetPipelineParams& params);

}  // namespace search_pipeline
}  // namespace mygramdb::server

namespace mygramdb::server {
struct TableContext;
}  // namespace mygramdb::server

namespace mygramdb::server::search_pipeline {

/**
 * @brief Build a `FullPipelineParams` from a `TableContext` plus shared dependencies.
 *
 * Centralises the parameter-construction code that was duplicated between
 * `HttpServer::HandleSearch` / `HandleCount` and `SearchHandler::BuildPipelineParams`.
 * Per-table fields (index, doc_store, ngram sizes, primary key, BM25 stats,
 * synonym dictionary) come from the table context; cross-table fields
 * (full_config, cache_manager, filter_threshold) come from the explicit
 * parameters.
 *
 * @param table_ctx Resolved table context. Must be non-null and contain valid
 *                  `index` and `doc_store` pointers; callers should validate
 *                  these up-front.
 * @param full_config Pointer to the full server config (may be null).
 * @param cache_manager Pointer to the shared cache manager (may be null).
 * @param filter_threshold FilterByNgrams/SearchAnd threshold; pass
 *                         `SearchHandler::GetFilterThreshold()` from request
 *                         handlers.
 * @param attach_bm25_stats When true, wires `bm25_stats` into the params
 *                         (SEARCH path needs them for `_score` sorting). Pass
 *                         false for COUNT-style callers that do not score.
 * @return Populated FullPipelineParams ready for `ExecuteFullPipeline`.
 */
FullPipelineParams BuildPipelineParamsFromContext(const TableContext& table_ctx, const config::Config* full_config,
                                                  cache::CacheManager* cache_manager, size_t filter_threshold,
                                                  bool attach_bm25_stats);

/**
 * @brief Build a `FacetPipelineParams` from a `TableContext` plus shared dependencies.
 *
 * Wraps BuildPipelineParamsFromContext and adds the table's configured filter
 * columns, which decide which columns may be faceted. The caller supplies its
 * own `load_in_progress` probe.
 *
 * @param table_ctx Resolved table context with valid `index` and `doc_store`.
 * @param full_config Pointer to the full server config (may be null).
 * @param cache_manager Pointer to the shared cache manager (may be null).
 * @param filter_threshold FilterByNgrams/SearchAnd threshold.
 * @return Populated FacetPipelineParams, less the `load_in_progress` probe.
 */
FacetPipelineParams BuildFacetPipelineParamsFromContext(const TableContext& table_ctx,
                                                        const config::Config* full_config,
                                                        cache::CacheManager* cache_manager, size_t filter_threshold);

}  // namespace mygramdb::server::search_pipeline
