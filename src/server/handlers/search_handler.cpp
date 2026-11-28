/**
 * @file search_handler.cpp
 * @brief Handler for SEARCH and COUNT commands
 */

#include "server/handlers/search_handler.h"

#include <algorithm>
#include <chrono>
#include <iterator>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "query/synonym_dictionary.h"
#include "server/log_field_names.h"
#include "server/search_pipeline.h"
#include "server/table_catalog.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::server {

namespace {

/// @brief Pick the optimization_used label for a given path + early-exit state.
const char* OptimizationLabel(search_pipeline::PipelinePath path, bool empty_term_detected) {
  switch (path) {
    case search_pipeline::PipelinePath::FUZZY:
      return empty_term_detected ? "fuzzy-search (empty posting list)" : "";  // detailed label set elsewhere
    case search_pipeline::PipelinePath::SYNONYM:
      return empty_term_detected ? "synonym-search (empty posting list)" : "synonym-expanded search";
    case search_pipeline::PipelinePath::REGULAR:
      return empty_term_detected ? "early-exit (empty posting list)" : "size-based term ordering";
    case search_pipeline::PipelinePath::CACHE_HIT:
    default:
      return "";
  }
}

}  // namespace

std::string SearchHandler::Handle(const query::Query& query, ConnectionContext& conn_ctx) {
  if (query.type == query::QueryType::SEARCH) {
    return HandleSearch(query, conn_ctx);
  }
  if (query.type == query::QueryType::COUNT) {
    return HandleCount(query, conn_ctx);
  }
  return ResponseFormatter::FormatError("Invalid query type for SearchHandler",
                                        mygram::utils::ErrorCode::kInternalError);
}

search_pipeline::FullPipelineParams SearchHandler::BuildPipelineParams(const query::Query& query,
                                                                       const PipelineOutput& output) const {
  (void)query;
  if (output.table_context != nullptr) {
    return search_pipeline::BuildPipelineParamsFromContext(*output.table_context, ctx_.full_config, ctx_.cache_manager,
                                                           filter_threshold_.load(std::memory_order_relaxed),
                                                           /*attach_bm25_stats=*/true);
  }

  // Fallback for the (defensive) case where the catalog lost the entry
  // between GetTableContext() and here. Use the data already projected onto
  // PipelineOutput so the pipeline can still execute against the resolved
  // index/doc_store. The pipeline will return an "Index not available" error
  // if those are also null.
  search_pipeline::FullPipelineParams params;
  params.current_index = output.current_index;
  params.current_doc_store = output.current_doc_store;
  params.full_config = ctx_.full_config;
  params.cache_manager = ctx_.cache_manager;
  params.ngram_size = output.current_ngram_size;
  params.kanji_ngram_size = output.current_kanji_ngram_size;
  params.cross_boundary_ngrams = output.current_cross_boundary;
  params.filter_threshold = filter_threshold_.load(std::memory_order_relaxed);
  return params;
}

void SearchHandler::PopulateInputDebugInfo(search_pipeline::PipelinePath path_taken,
                                           const search_pipeline::FullPipelineParams& params, PipelineOutput& output) {
  // search_terms reflects the terms actually fed to the search engine.
  output.debug_info.search_terms = output.all_search_terms;

  if (path_taken == search_pipeline::PipelinePath::SYNONYM && params.synonym_dict != nullptr) {
    // Synonym path: re-expand terms to recover variant n-grams for debug only.
    // ExecuteFullPipeline drops the per-variant SearchTermInfo after computing
    // results; recreating it here avoids changing the public output struct
    // and only runs when debug_mode is enabled.
    auto synonym_groups = search_pipeline::ExpandTermsWithSynonyms(
        output.all_search_terms, params.synonym_dict, output.current_index, output.current_ngram_size,
        output.current_kanji_ngram_size, output.current_cross_boundary);
    for (const auto& group : synonym_groups) {
      for (const auto& variant : group.variants) {
        for (const auto& ngram : variant.ngrams) {
          output.debug_info.ngrams_used.push_back(ngram);
        }
        output.debug_info.posting_list_sizes.push_back(variant.estimated_size);
      }
    }
    return;
  }

  // Fuzzy / regular path: copy from term_infos populated by ExecuteFullPipeline.
  for (const auto& ti : output.term_infos) {
    for (const auto& ngram : ti.ngrams) {
      output.debug_info.ngrams_used.push_back(ngram);
    }
    output.debug_info.posting_list_sizes.push_back(ti.estimated_size);
  }
}

void SearchHandler::PopulateCacheHitDebugInfo(const search_pipeline::FullPipelineOutput& pipeline_output,
                                              PipelineOutput& output) {
  output.debug_info.search_terms = output.all_search_terms;
  for (const auto& term_info : output.term_infos) {
    output.debug_info.ngrams_used.insert(output.debug_info.ngrams_used.end(), term_info.ngrams.begin(),
                                         term_info.ngrams.end());
    output.debug_info.posting_list_sizes.push_back(term_info.estimated_size);
  }
  output.debug_info.query_time_ms = pipeline_output.query_time_ms;
  output.debug_info.final_results = output.results.size();
  output.debug_info.pipeline_stage_counts_available = false;
  output.debug_info.cache_info.status = query::CacheDebugInfo::Status::HIT;
  output.debug_info.cache_info.cache_age_ms = pipeline_output.cache_age_ms;
  output.debug_info.cache_info.cache_saved_ms = pipeline_output.cache_saved_ms;
}

void SearchHandler::PopulateEmptyTermDebugInfo(search_pipeline::PipelinePath path_taken,
                                               const search_pipeline::FullPipelineOutput& pipeline_output,
                                               PipelineOutput& output) {
  output.debug_info.optimization_used = OptimizationLabel(path_taken, /*empty_term_detected=*/true);
  output.debug_info.final_results = 0;
  output.debug_info.query_time_ms = pipeline_output.query_time_ms;
  output.debug_info.index_time_ms = pipeline_output.query_time_ms;
}

void SearchHandler::PopulatePostPipelineDebugInfo(const query::Query& query,
                                                  const search_pipeline::FullPipelineOutput& pipeline_output,
                                                  PipelineOutput& output) const {
  output.debug_info.total_candidates = pipeline_output.total_candidates;
  output.debug_info.after_intersection = pipeline_output.after_intersection;
  output.debug_info.after_not = pipeline_output.after_not;
  output.debug_info.after_filters = pipeline_output.after_filters;

  // Path-specific optimization label.
  if (pipeline_output.path_taken == search_pipeline::PipelinePath::FUZZY) {
    // Fuzzy path: append the configured edit distance.
    int distance = query.fuzzy_max_distance.value_or(1);
    output.debug_info.optimization_used = "fuzzy-search (distance=" + std::to_string(distance) + ")";
  } else {
    output.debug_info.optimization_used = OptimizationLabel(pipeline_output.path_taken, /*empty_term_detected=*/false);
  }

  output.debug_info.query_time_ms = pipeline_output.query_time_ms;
  output.debug_info.index_time_ms = pipeline_output.query_time_ms;

  // Map the pipeline's authoritative miss reason to the debug protocol's
  // CacheDebugInfo::Status. Stale and Invalidated both report invalidated,
  // Disabled reports disabled, and everything else reports not_found.
  switch (pipeline_output.cache_miss_reason) {
    case search_pipeline::CacheMissReason::kHit:
      // Should not reach here: the cache-hit branch is handled by
      // PopulateCacheHitDebugInfo. Treat as not-found to keep the field set.
      output.debug_info.cache_info.status = query::CacheDebugInfo::Status::MISS_NOT_FOUND;
      output.debug_info.cache_info.query_cost_ms = output.query_time_ms;
      break;
    case search_pipeline::CacheMissReason::kStale:
    case search_pipeline::CacheMissReason::kInvalidated:
      output.debug_info.cache_info.status = query::CacheDebugInfo::Status::MISS_INVALIDATED;
      output.debug_info.cache_info.query_cost_ms = output.query_time_ms;
      break;
    case search_pipeline::CacheMissReason::kNotFound:
    case search_pipeline::CacheMissReason::kCostBelowThreshold:
      output.debug_info.cache_info.status = query::CacheDebugInfo::Status::MISS_NOT_FOUND;
      output.debug_info.cache_info.query_cost_ms = output.query_time_ms;
      break;
    case search_pipeline::CacheMissReason::kDisabled:
      output.debug_info.cache_info.status = query::CacheDebugInfo::Status::MISS_DISABLED;
      break;
  }
}

std::string SearchHandler::ExecuteSearchPipeline(const query::Query& query, ConnectionContext& conn_ctx,
                                                 std::chrono::steady_clock::time_point request_start,
                                                 PipelineOutput& output) {
  // Resolve the table context required by both the search and any debug
  // bookkeeping that follows. The caller has already run CheckTableAvailable().
  auto table_ctx = GetResolvedTableContext(query.table);
  if (!table_ctx) {
    return ResponseFormatter::FormatError(table_ctx.error());
  }
  output.current_index = table_ctx->index;
  output.current_doc_store = table_ctx->doc_store;
  output.table_context = table_ctx->table_context;
  output.current_ngram_size = table_ctx->ngram_size;
  output.current_kanji_ngram_size = table_ctx->kanji_ngram_size;
  output.generation_lock = std::move(table_ctx->generation_lock);
  if (output.current_index == nullptr) {
    return ResponseFormatter::FormatError("Index not available", mygram::utils::ErrorCode::kInternalError);
  }
  output.current_cross_boundary = output.current_index->GetCrossBoundaryNgrams();

  // Delegate the actual search to the unified pipeline shared with HTTP.
  auto params = BuildPipelineParams(query, output);
  auto pipeline_output = search_pipeline::ExecuteFullPipeline(query, params);
  if (!pipeline_output) {
    return ResponseFormatter::FormatError(pipeline_output.error());
  }

  // Project pipeline output into PipelineOutput consumed by HandleSearch /
  // HandleCount.
  output.results = std::move(pipeline_output->results);
  output.all_search_terms = std::move(pipeline_output->all_search_terms);
  output.term_infos = std::move(pipeline_output->term_infos);
  output.query_time_ms = pipeline_output->query_time_ms;
  // Mirror the authoritative cache hit signal so the caller can branch
  // independently of debug_mode (debug_info is only populated when debug_mode
  // is true; relying on it for control flow caused cache hits to skip the
  // optimized early-return path in the common non-debug case).
  output.cache_hit = pipeline_output->cache_hit;
  output.semantics_reproducible_by_single_term_ngram_and =
      pipeline_output->semantics_reproducible_by_single_term_ngram_and;
  if (conn_ctx.debug_mode && pipeline_output->canonical_cache_key.has_value()) {
    const auto& [hash_high, hash_low] = *pipeline_output->canonical_cache_key;
    output.debug_info.cache_info.cache_key = cache::CacheKey{hash_high, hash_low}.ToString();
  }

  // Populate debug_info if requested. The cache-hit path produces a different
  // set of debug fields than the cache-miss paths.
  if (conn_ctx.debug_mode) {
    if (pipeline_output->cache_hit) {
      if (output.term_infos.empty() && !output.all_search_terms.empty()) {
        output.term_infos =
            search_pipeline::GenerateTermInfos(output.all_search_terms, output.current_index, output.current_ngram_size,
                                               output.current_kanji_ngram_size, output.current_cross_boundary);
      }
      PopulateCacheHitDebugInfo(*pipeline_output, output);
    } else {
      PopulateInputDebugInfo(pipeline_output->path_taken, params, output);
      if (pipeline_output->empty_term_detected) {
        PopulateEmptyTermDebugInfo(pipeline_output->path_taken, *pipeline_output, output);
      } else {
        PopulatePostPipelineDebugInfo(query, *pipeline_output, output);
      }
    }
  }

  // Emit per-request structured log so operators can correlate cache_hit /
  // result_count with end-to-end latency. Done after success projection so
  // the fields are populated; the request_start timer captures any overhead
  // between entry and pipeline completion.
  const auto request_elapsed = std::chrono::steady_clock::now() - request_start;
  const double elapsed_ms = std::chrono::duration<double, std::milli>(request_elapsed).count();
  mygram::utils::StructuredLog()
      .Event("search_completed")
      .Field(log_fields::kFieldTable, query.table)
      .Field("query_time_ms", elapsed_ms)
      .Field("result_count", static_cast<int64_t>(output.results.size()))
      .Field("cache_hit", output.cache_hit)
      .Debug();

  return "";  // Success
}

std::vector<std::string> SearchHandler::GenerateHighlightSnippets(
    const query::Query& query, const PipelineOutput& output, const std::vector<storage::DocId>& paginated_results) {
  if (!query.highlight.has_value()) {
    return {};
  }

  const auto* synonym_dict = output.table_context != nullptr ? output.table_context->synonym_dict.get() : nullptr;
  return search_pipeline::GenerateHighlightSnippets(query.highlight.value(), output.all_search_terms, paginated_results,
                                                    output.current_index, output.current_doc_store, synonym_dict);
}

std::string SearchHandler::HandleSearch(const query::Query& query, ConnectionContext& conn_ctx) {
  // Latency logged at DEBUG spans handler entry through projection, gate included.
  const auto request_start = std::chrono::steady_clock::now();
  auto table_key = CheckTableAvailable(query.table);
  if (!table_key) {
    return ResponseFormatter::FormatError(table_key.error());
  }
  const query::Query canonical_query = CanonicalizeQueryTable(query, *table_key);

  PipelineOutput output;
  std::string pipeline_error = ExecuteSearchPipeline(canonical_query, conn_ctx, request_start, output);
  if (!pipeline_error.empty()) {
    return pipeline_error;
  }

  // Check if this was an early-exit (empty posting list) or cache hit without index context
  if (output.current_doc_store == nullptr) {
    return ResponseFormatter::FormatError("Document store not available", mygram::utils::ErrorCode::kInternalError);
  }

  // Check for cache hit path - results are already final, just need pagination.
  // Use the authoritative cache_hit signal that is set regardless of debug
  // mode, instead of the debug_info status which is only populated when
  // conn_ctx.debug_mode == true.
  bool is_cache_hit = output.cache_hit;

  size_t total_results = output.results.size();

  std::string primary_key_column = "id";  // default
  if (output.table_context != nullptr) {
    primary_key_column = output.table_context->config.primary_key;
  }
  const auto& effective_query = canonical_query;
  const bool is_score_sort = effective_query.order_by.has_value() && effective_query.order_by->IsScoreSort();

  if (conn_ctx.debug_mode) {
    query::OrderByClause order_by;
    bool order_by_implicit = false;
    if (effective_query.order_by.has_value()) {
      order_by = effective_query.order_by.value();
    } else {
      order_by.column = "";
      order_by.order = query::SortOrder::DESC;
      order_by_implicit = true;
    }

    std::string order_str = order_by.column.empty() ? primary_key_column : order_by.column;
    order_str += (order_by.order == query::SortOrder::ASC) ? " ASC" : " DESC";
    if (order_by_implicit) {
      order_str += " (default)";
    }
    output.debug_info.order_by_applied = order_str;
    output.debug_info.limit_applied = effective_query.limit;
    output.debug_info.offset_applied = effective_query.offset;
    output.debug_info.limit_explicit = effective_query.limit_explicit;
    output.debug_info.offset_explicit = effective_query.offset_explicit;
  }

  const auto* synonym_dict = output.table_context != nullptr ? output.table_context->synonym_dict.get() : nullptr;
  auto topn = search_pipeline::ApplySearchTopNOptimization(
      effective_query, output.current_index, output.current_doc_store, ctx_.full_config, output.term_infos,
      output.all_search_terms, output.semantics_reproducible_by_single_term_ngram_and, is_cache_hit, primary_key_column,
      output.results, synonym_dict);
  if (topn.applicable) {
    total_results = topn.total_results;
    if (conn_ctx.debug_mode) {
      if (topn.optimized) {
        std::string direction = topn.reverse ? "DESC" : "ASC";
        if (topn.single_ngram) {
          output.debug_info.optimization_used = "Index GetTopN (single-ngram + " + direction + " + limit)";
        } else {
          output.debug_info.optimization_used = "Index GetTopN (streaming intersection + " + direction + " + limit)";
        }
      } else if (topn.reused_existing) {
        output.debug_info.optimization_used = "reuse-fetch (small result set)";
      } else if (topn.no_results) {
        output.debug_info.optimization_used = "no results (optimization skipped)";
      }
    }
  }

  // This defensive guard covers stores with text retention disabled. In
  // production, normalized text is retained regardless of memory.verify_text.
  if (effective_query.highlight.has_value() && output.current_doc_store != nullptr &&
      !output.current_doc_store->IsStoreTextsEnabled()) {
    return ResponseFormatter::FormatError(
        "HIGHLIGHT requires normalized text in the document store. memory.verify_text controls substring "
        "post-filtering only; it does not enable text retention.",
        mygram::utils::ErrorCode::kNotImplemented);
  }

  // A relevance sort reports the scored set as the total; every other order
  // reports the pre-pagination count the TopN optimization may have refined.
  search_pipeline::RelevanceSortParams score_params;
  score_params.index = output.current_index;
  score_params.doc_store = output.current_doc_store;
  score_params.full_config = ctx_.full_config;
  score_params.bm25_stats = output.table_context != nullptr ? &output.table_context->bm25_stats : nullptr;
  score_params.ngram_size = output.current_ngram_size;
  score_params.kanji_ngram_size = output.current_kanji_ngram_size;
  score_params.cross_boundary_ngrams = output.current_cross_boundary;
  const size_t response_total = is_score_sort ? output.results.size() : total_results;

  auto sorted_result = search_pipeline::SortAndPaginateResults(effective_query, output.results, output.all_search_terms,
                                                               output.term_infos, score_params, primary_key_column);
  if (!sorted_result.has_value()) {
    return ResponseFormatter::FormatError(sorted_result.error());
  }

  auto sorted_results = std::move(sorted_result.value());
  if (conn_ctx.debug_mode) {
    output.debug_info.final_results = sorted_results.size();
  }
  const query::DebugInfo* debug_info = conn_ctx.debug_mode ? &output.debug_info : nullptr;

  if (effective_query.highlight.has_value()) {
    auto snippets = GenerateHighlightSnippets(effective_query, output, sorted_results);
    return ResponseFormatter::FormatSearchResponseWithHighlights(sorted_results, response_total,
                                                                 output.current_doc_store, snippets, debug_info);
  }

  return ResponseFormatter::FormatSearchResponse(sorted_results, response_total, output.current_doc_store, debug_info);
}

std::string SearchHandler::HandleCount(const query::Query& query, ConnectionContext& conn_ctx) {
  // Latency logged at DEBUG spans handler entry through projection, gate included.
  const auto request_start = std::chrono::steady_clock::now();
  auto table_key = CheckTableAvailable(query.table);
  if (!table_key) {
    return ResponseFormatter::FormatError(table_key.error());
  }
  const query::Query canonical_query = CanonicalizeQueryTable(query, *table_key);

  PipelineOutput output;
  std::string pipeline_error = ExecuteSearchPipeline(canonical_query, conn_ctx, request_start, output);
  if (!pipeline_error.empty()) {
    return pipeline_error;
  }

  if (conn_ctx.debug_mode) {
    output.debug_info.final_results = output.results.size();
    return ResponseFormatter::FormatCountResponse(output.results.size(), &output.debug_info);
  }

  return ResponseFormatter::FormatCountResponse(output.results.size());
}

}  // namespace mygramdb::server
