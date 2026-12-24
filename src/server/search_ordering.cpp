/**
 * @file search_ordering.cpp
 * @brief Relevance scoring, sorting and pagination of search results
 */

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/bm25_scorer.h"
#include "query/result_sorter.h"
#include "query/synonym_dictionary.h"
#include "server/search_pipeline.h"
#include "server/search_pipeline_internal.h"
#include "server/server_types.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {

using internal::RequiresExactTextForHybridFragments;
using internal::ShouldApplyVerifyText;
using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;
TopNOptimizationResult ApplySearchTopNOptimization(
    const query::Query& query, index::Index* current_index, storage::DocumentStore* current_doc_store,
    const config::Config* full_config, const std::vector<SearchTermInfo>& term_infos,
    const std::vector<std::string>& all_search_terms, bool semantics_reproducible_by_single_term_ngram_and,
    bool cache_hit, const std::string& primary_key_column, std::vector<storage::DocId>& results,
    const query::SynonymDictionary* synonym_dict) {
  TopNOptimizationResult result;
  if (current_index == nullptr || current_doc_store == nullptr) {
    return result;
  }

  // A cache hit never has term_infos, so its eligibility for a single-term
  // ngram-AND slice is derived from the query shape instead: mirrors the
  // miss path's own fuzzy path (a separate early return before
  // semantics_reproducible_by_single_term_ngram_and is ever computed) and
  // synonym path (params.synonym_dict != nullptr also returns early there),
  // so a non-fuzzy, non-synonym-configured single-term query is exactly the
  // shape that flag would have been true for.
  bool single_term_ngram_and_shape = false;
  if (cache_hit) {
    const bool has_synonym_dict = synonym_dict != nullptr && !synonym_dict->IsEmpty();
    const bool hybrid_exact_required = RequiresExactTextForHybridFragments(
        all_search_terms, current_index, current_index->GetNgramSize(), current_index->GetKanjiNgramSize(),
        current_index->GetCrossBoundaryNgrams());
    single_term_ngram_and_shape = all_search_terms.size() == 1 && !query.fuzzy_max_distance.has_value() &&
                                  !has_synonym_dict && !hybrid_exact_required;
  } else {
    if (term_infos.empty() || term_infos[0].ngrams.empty() || term_infos[0].estimated_size == 0) {
      return result;
    }
    single_term_ngram_and_shape = semantics_reproducible_by_single_term_ngram_and && term_infos.size() == 1;
  }

  result.considered = true;

  query::OrderByClause order_by;
  if (query.order_by.has_value()) {
    order_by = query.order_by.value();
  } else {
    order_by.column = "";
    order_by.order = query::SortOrder::DESC;
  }

  auto equals_ignore_case = [](const std::string& lhs, const std::string& rhs) {
    return mygram::utils::EqualsAsciiCaseInsensitive(lhs, rhs);
  };

  const bool is_primary_key_order = order_by.IsPrimaryKey() || equals_ignore_case(order_by.column, primary_key_column);
  const bool is_score_sort = query.order_by.has_value() && query.order_by->IsScoreSort();
  const bool verify_text_required =
      full_config != nullptr && ShouldApplyVerifyText(full_config->memory.verify_text, all_search_terms);
  const bool doc_id_order_matches_primary_key = current_doc_store->IsPrimaryKeyDocIdOrderValid();

  // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  constexpr uint32_t kMaxOffsetForOptimization = 10000;
  constexpr double kReuseThreshold = 0.5;
  // NOLINTEND(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)

  result.applicable = single_term_ngram_and_shape && query.not_terms.empty() && query.filters.empty() &&
                      query.limit > 0 && query.offset <= kMaxOffsetForOptimization && is_primary_key_order &&
                      !is_score_sort && !verify_text_required && doc_id_order_matches_primary_key;
  if (!result.applicable) {
    return result;
  }

  result.total_results = results.size();
  result.reverse = order_by.order == query::SortOrder::DESC;
  // Debug-info cosmetic only (see search_handler.cpp's optimization_used
  // string); a cache hit's slice is a pure vector operation either way, so
  // there is no term_infos to report a single-ngram fast path from.
  result.single_ngram = !cache_hit && term_infos[0].ngrams.size() == 1;
  if (result.total_results == 0) {
    result.no_results = true;
    return result;
  }

  const size_t index_limit = query.offset + query.limit;
  const bool should_reuse =
      (static_cast<double>(index_limit) / static_cast<double>(result.total_results)) > kReuseThreshold;
  if (should_reuse) {
    result.reused_existing = true;
    return result;
  }

  // `results` is already the full, ascending-sorted intersection this
  // function's own total_results was read from; slicing it directly (rather
  // than re-running SearchAnd with a limit) keeps the reported total and the
  // returned page derived from the same point-in-time index read, and avoids
  // paying for posting-list intersection twice.
  const size_t take = std::min(index_limit, results.size());
  if (result.reverse) {
    std::vector<storage::DocId> top(results.end() - static_cast<std::ptrdiff_t>(take), results.end());
    std::reverse(top.begin(), top.end());
    results = std::move(top);
  } else {
    results.resize(take);
  }
  result.optimized = true;
  return result;
}

mygram::utils::Expected<std::vector<storage::DocId>, mygram::utils::Error> ScoreAndSortByRelevance(
    const query::Query& query, const std::vector<storage::DocId>& results,
    const std::vector<std::string>& all_search_terms, std::vector<SearchTermInfo>& term_infos,
    const RelevanceSortParams& params) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (params.full_config == nullptr || !params.full_config->bm25.enable) {
    return MakeUnexpected(
        MakeError(ErrorCode::kQueryInvalidSort, "SORT _score requires BM25 to be enabled in configuration"));
  }
  // Production stores retain normalized text regardless of memory.verify_text.
  if (params.doc_store == nullptr || !params.doc_store->IsStoreTextsEnabled()) {
    return MakeUnexpected(
        MakeError(ErrorCode::kNotImplemented,
                  "SORT _score requires normalized text in the document store. memory.verify_text controls substring "
                  "post-filtering only; it does not enable text retention."));
  }
  if (params.index == nullptr || params.bm25_stats == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kTableNotFound, "table not found"));
  }

  // Regenerate term_infos when document frequencies are missing (the cache-hit
  // path skips GenerateTermInfos).
  const bool needs_term_doc_freq = std::any_of(term_infos.begin(), term_infos.end(),
                                               [](const auto& term_info) { return !term_info.term_doc_freq_computed; });
  if ((term_infos.empty() || needs_term_doc_freq) && !all_search_terms.empty()) {
    term_infos = GenerateTermInfos(all_search_terms, params.index, params.ngram_size, params.kanji_ngram_size,
                                   params.cross_boundary_ngrams, /*compute_term_doc_freq=*/true, params.doc_store);
  }

  // Reuse pre-computed term_infos (already normalized and ngram-generated).
  //
  // BM25Scorer consumes the two vectors as parallel arrays, so index i of one
  // must describe the same query term as index i of the other. term_infos are
  // ordered by posting-list size and a cache hit supplies them directly, so
  // their positions do not correspond to all_search_terms: an entry that
  // carries no normalized term leaves both vectors rather than being resolved
  // positionally against that other sequence.
  std::vector<std::string> normalized_terms;
  std::vector<uint64_t> term_dfs;
  normalized_terms.reserve(term_infos.size());
  term_dfs.reserve(term_infos.size());
  for (const auto& term_info : term_infos) {
    if (term_info.normalized_term.empty()) {
      continue;
    }
    normalized_terms.push_back(term_info.normalized_term);
    term_dfs.push_back(term_info.term_doc_freq);
  }

  const auto& bm25_config = params.full_config->bm25;
  const index::BM25Params bm25_params{bm25_config.k1, bm25_config.b};
  auto scored = index::BM25Scorer::ScoreDocuments(results, normalized_terms, term_dfs, *params.doc_store,
                                                  params.bm25_stats->doc_count.load(std::memory_order_relaxed),
                                                  params.bm25_stats->avg_doc_length(), bm25_params);
  if (!scored) {
    return MakeUnexpected(scored.error());
  }

  std::vector<double> scores;
  scores.reserve(scored->size());
  for (const auto& scored_doc : *scored) {
    scores.push_back(scored_doc.score);
  }

  return query::ResultSorter::SortByScore(results, scores, query.order_by->order, query.limit, query.offset);
}

mygram::utils::Expected<std::vector<storage::DocId>, mygram::utils::Error> SortAndPaginateResults(
    const query::Query& query, FullPipelineOutput& output, const RelevanceSortParams& params,
    const std::string& primary_key_column) {
  const bool primary_key_order = !query.order_by.has_value() || query.order_by->IsPrimaryKey() ||
                                 mygram::utils::EqualsAsciiCaseInsensitive(query.order_by->column, primary_key_column);
  if (primary_key_order && params.doc_store != nullptr) {
    const bool descending = !query.order_by.has_value() || query.order_by->order == query::SortOrder::DESC;
    using OptionalPage = std::optional<std::vector<storage::DocId>>;
    mygram::utils::Expected<OptionalPage, mygram::utils::Error> page{OptionalPage{}};
    if (output.match_set != nullptr) {
      page = query::ResultSorter::PrimaryKeyOrderPage(*output.match_set, *output.pk_order_exceptions, *params.doc_store,
                                                      descending, query.offset, query.limit);
    } else if (!output.results.empty() && std::is_sorted(output.results.begin(), output.results.end())) {
      // Taken after the results exist, as the exception set must be.
      auto exceptions = params.doc_store->SnapshotPrimaryKeyOrderExceptions();
      if (!exceptions) {
        return mygram::utils::MakeUnexpected(exceptions.error());
      }
      output.pk_order_exceptions = std::move(*exceptions);
      page = query::ResultSorter::PrimaryKeyOrderPage(output.results, *output.pk_order_exceptions, *params.doc_store,
                                                      descending, query.offset, query.limit);
    }
    if (!page) {
      return mygram::utils::MakeUnexpected(page.error());
    }
    if (page->has_value()) {
      return std::move(**page);
    }
  }

  if (output.match_set != nullptr) {
    output.results = mygram::utils::RoaringToVector(*output.match_set);
  }
  if (!query.order_by.has_value() || !query.order_by->IsScoreSort()) {
    return query::ResultSorter::SortAndPaginate(output.results, *params.doc_store, query, primary_key_column);
  }
  return ScoreAndSortByRelevance(query, output.results, output.all_search_terms, output.term_infos, params);
}

}  // namespace mygramdb::server::search_pipeline
