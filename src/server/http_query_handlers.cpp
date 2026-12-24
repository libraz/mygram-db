/**
 * @file http_query_handlers.cpp
 * @brief HTTP handlers of the /tables/ routes: search, count, facet and document lookup
 */

#include <array>
#include <cstdint>
#include <limits>
#include <nlohmann/json.hpp>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "config/config.h"
#include "query/query_parser.h"
#include "server/handlers/search_handler.h"
#include "server/http_query_request.h"
#include "server/http_request_utils.h"
#include "server/http_server.h"
#include "server/readiness.h"
#include "server/search_pipeline.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"
#include "storage/filter_index.h"
#include "utils/string_utils.h"

#ifdef USE_MYSQL
#include "server/sync_operation_manager.h"
#endif

using json = nlohmann::json;

namespace mygramdb::server {

namespace {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;

json FilterValueToJson(const storage::FilterValue& value) {
  json serialized = nullptr;
  std::visit(
      [&](const auto& arg) {
        using T = std::decay_t<decltype(arg)>;
        if constexpr (std::is_same_v<T, std::monostate>) {
          serialized = nullptr;
        } else if constexpr (std::is_same_v<T, storage::TimeValue>) {
          // TimeValue: serialize as seconds
          serialized = arg.seconds;
        } else {
          serialized = arg;
        }
      },
      value);
  return serialized;
}

search_pipeline::RelevanceSortParams BuildRelevanceSortParams(TableContext& table_ctx,
                                                              const config::Config* full_config) {
  search_pipeline::RelevanceSortParams score_params;
  score_params.index = table_ctx.index.get();
  score_params.doc_store = table_ctx.doc_store.get();
  score_params.full_config = full_config;
  score_params.bm25_stats = &table_ctx.bm25_stats;
  score_params.ngram_size = table_ctx.config.ngram_size;
  score_params.kanji_ngram_size = table_ctx.config.kanji_ngram_size;
  score_params.cross_boundary_ngrams = table_ctx.config.cross_boundary_ngrams;
  return score_params;
}

/// @brief Serialize a document's filter values as a JSON object.
json FilterMapToJson(const storage::FilterMap& filters) {
  json filters_obj;
  for (const auto& [key, value] : filters) {
    filters_obj[key] = FilterValueToJson(value);
  }
  return filters_obj;
}

}  // namespace

HttpServer::TableContextLookup HttpServer::ResolveHttpTableContext(const std::string& table_name) {
  TableContextLookup result;

  // Multi-database configurations require a qualified `database.table` identity.
  if (config::RequiresQualifiedTableReferences(full_config_) &&
      !query::QueryParser::IsDatabaseQualifiedTableName(table_name)) {
    result.error = MakeError(ErrorCode::kTableNotFound,
                             "Bare table names are not supported; use <database>.<table>: " + table_name);
    return result;
  }

  // Resolve a (possibly bare) identity to the canonical qualified key.
  auto resolved = ResolveTableKey(table_contexts_, table_name);
  if (!resolved.has_value()) {
    result.error = MakeError(ErrorCode::kTableNotFound, "Table not found: " + table_name);
    return result;
  }

  auto table_iter = table_contexts_.find(*resolved);
  if (table_iter == table_contexts_.end()) {
    result.error = MakeError(ErrorCode::kTableNotFound, "Table not found: " + table_name);
    return result;
  }

  if (!table_iter->second->index || !table_iter->second->doc_store) {
    result.error = MakeError(ErrorCode::kInternalError, "Table context has null index or doc_store");
    return result;
  }

  result.table_ctx = table_iter->second;
  result.table_key = *resolved;
  return result;
}

bool HttpServer::RejectIfTableUnavailable(const std::string& table_key, httplib::Response& res) const {
  bool syncing = table_syncing_checker_ && table_syncing_checker_(table_key);
#ifdef USE_MYSQL
  if (!syncing && sync_manager_ != nullptr) {
    const auto syncing_tables = sync_manager_->GetSyncingTables();
    syncing = syncing_tables.find(table_key) != syncing_tables.end();
  }
#endif
  if (syncing) {
    SendError(res, MakeError(ErrorCode::kServerNotReady, TableSynchronizingMessage(table_key)));
    return true;
  }
  if (!initial_data_.IsTableInitialized(table_key)) {
    SendError(res, MakeError(ErrorCode::kServerNotReady, TableNotInitializedMessage(table_key)));
    return true;
  }
  return false;
}

std::optional<json> HttpServer::ParseHttpJsonRequest(const httplib::Request& req, httplib::Response& res) {
  if (!HasJsonContentType(req)) {
    SendError(res, kHttpUnsupportedMediaType,
              MakeError(ErrorCode::kNetworkInvalidRequest, "Content-Type must be application/json"));
    return std::nullopt;
  }
  auto body = ParseHttpJsonBody(req.body);
  if (!body) {
    SendError(res, body.error());
    return std::nullopt;
  }
  return std::move(*body);
}

std::optional<HttpServer::LockedHttpTable> HttpServer::AcquireHttpTable(const std::string& table_name,
                                                                        httplib::Response& res) {
  if (loading_ != nullptr && loading_->load()) {
    SendError(res, MakeError(ErrorCode::kServerLoading, "Server is loading, please try again later"));
    return std::nullopt;
  }

  auto lookup = ResolveHttpTableContext(table_name);
  if (lookup.table_ctx == nullptr) {
    SendError(res, lookup.error.value());
    return std::nullopt;
  }
  if (RejectIfTableUnavailable(lookup.table_key, res)) {
    return std::nullopt;
  }

  LockedHttpTable table;
  table.generation_lock = std::shared_lock<mygram::utils::WriterTurnMutex>(*lookup.table_ctx->generation_mutex);
  table.table_ctx = lookup.table_ctx;
  table.table_key = std::move(lookup.table_key);
  return table;
}

std::optional<HttpServer::PreparedHttpQuery> HttpServer::BindHttpQuery(query::Query parsed_query,
                                                                       httplib::Response& res) {
  RecordCommand(parsed_query.type);
  auto table = AcquireHttpTable(parsed_query.table, res);
  if (!table) {
    return std::nullopt;
  }
  // Cache keys are built from the canonical table name.
  parsed_query.table = std::move(table->table_key);

  PreparedHttpQuery prepared;
  prepared.generation_lock = std::move(table->generation_lock);
  prepared.table_ctx = table->table_ctx;
  prepared.query = std::move(parsed_query);
  return prepared;
}

bool HttpServer::ApplyHttpQueryOptions(const json& body, httplib::Response& res, query::Query& parsed_query,
                                       bool apply_pagination, bool apply_ranked_options) {
  if (apply_pagination) {
    if (body.contains("limit")) {
      if (!body["limit"].is_number_integer()) {
        SendError(res, MakeError(ErrorCode::kQueryInvalidLimit, "Invalid limit: must be an integer"));
        return false;
      }
      const int64_t limit = JsonIntegerSaturated(body["limit"]);
      if (limit <= 0) {
        SendError(res, MakeError(ErrorCode::kQueryInvalidLimit, "Invalid limit: must be between 1 and " +
                                                                    std::to_string(config::defaults::kMaxLimit)));
        return false;
      }
      if (auto result = query::QueryParser::ValidateLimitUpperBound(static_cast<uint64_t>(limit)); !result) {
        SendError(res, result.error());
        return false;
      }
      parsed_query.limit = static_cast<uint32_t>(limit);
      parsed_query.limit_explicit = true;
    }

    if (body.contains("offset")) {
      if (!body["offset"].is_number_integer()) {
        SendError(res, MakeError(ErrorCode::kQueryInvalidOffset, "Invalid offset: must be an integer"));
        return false;
      }
      const int64_t offset = JsonIntegerSaturated(body["offset"]);
      if (offset < 0 || static_cast<uint64_t>(offset) > std::numeric_limits<uint32_t>::max()) {
        SendError(res,
                  MakeError(ErrorCode::kQueryInvalidOffset, "Invalid offset: must be between 0 and " +
                                                                std::to_string(std::numeric_limits<uint32_t>::max())));
        return false;
      }
      parsed_query.offset = static_cast<uint32_t>(offset);
      parsed_query.offset_explicit = true;
    }

    if (!parsed_query.limit_explicit) {
      parsed_query.limit = static_cast<uint32_t>(default_limit_.load(std::memory_order_acquire));
    }
  }

  if (body.contains("filters") && !body["filters"].is_object()) {
    SendError(res, MakeError(ErrorCode::kQueryInvalidFilter, "Field 'filters' must be an object"));
    return false;
  }
  if (body.contains("filters")) {
    if (auto result = ParseFiltersFromJson(body["filters"], parsed_query); !result) {
      SendError(res, result.error());
      return false;
    }
  }

  if (apply_ranked_options && body.contains("sort")) {
    if (auto result = ParseSortFromJson(body["sort"], parsed_query); !result) {
      SendError(res, result.error());
      return false;
    }
  }
  if (apply_ranked_options && body.contains("highlight")) {
    if (auto result = ParseHighlightFromJson(body["highlight"], parsed_query); !result) {
      SendError(res, result.error());
      return false;
    }
  }
  if (apply_ranked_options && body.contains("fuzzy")) {
    if (auto result = ParseFuzzyFromJson(body["fuzzy"], parsed_query); !result) {
      SendError(res, result.error());
      return false;
    }
  }
  if (auto result = query::QueryParser::ValidateTextlessClauses(parsed_query); !result) {
    SendError(res, result.error());
    return false;
  }

  query::QueryParser length_validator;
  length_validator.SetMaxQueryLength(max_query_length_.load(std::memory_order_acquire));
  if (auto result = length_validator.ValidateQueryLength(parsed_query); !result) {
    SendError(res, result.error());
    return false;
  }
  return true;
}

bool HttpServer::ValidateHttpQueryText(const std::string& query_text, httplib::Response& res) const {
  for (const char character : query_text) {
    if (character == '\r' || character == '\n' || character == '\0') {
      SendError(res, MakeError(ErrorCode::kQueryInvalidToken, "Query text contains invalid control characters"));
      return false;
    }
  }
  // An empty q, or one made only of the whitespace the tokenizer separates on, is never "no search text".
  bool blank = true;
  for (size_t pos = 0; blank && pos < query_text.size();) {
    size_t char_len = 0;
    blank = mygram::utils::IsUnicodeWhitespace(query_text, pos, char_len);
    pos += char_len;
  }
  if (blank) {
    SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Field 'q' must be non-empty"));
    return false;
  }

  // Length is checked once, on the assembled query expression, exactly as the
  // TCP surface checks it.
  return true;
}

std::optional<HttpServer::PreparedHttpQuery> HttpServer::PrepareHttpSearchQuery(const httplib::Request& req,
                                                                                httplib::Response& res,
                                                                                const std::string& command,
                                                                                bool apply_pagination) {
  const auto parsed_body = ParseHttpJsonRequest(req, res);
  if (!parsed_body) {
    return std::nullopt;
  }
  const json& body = *parsed_body;

  // An absent q selects every row; a present one must be a string.
  if (body.contains("q") && !body["q"].is_string()) {
    SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Field 'q' must be a string"));
    return std::nullopt;
  }

  if (!apply_pagination) {
    static constexpr std::array<std::string_view, 5> kCountRejectedFields = {"limit", "offset", "sort", "highlight",
                                                                             "fuzzy"};
    for (const auto field : kCountRejectedFields) {
      if (body.contains(std::string(field))) {
        SendError(res, MakeError(ErrorCode::kQuerySyntaxError,
                                 "Field '" + std::string(field) +
                                     "' is not supported by COUNT; use /search for ranked or paginated results"));
        return std::nullopt;
      }
    }
  }

  std::string query_text;
  if (body.contains("q")) {
    query_text = body["q"].get<std::string>();
    if (!ValidateHttpQueryText(query_text, res)) {
      return std::nullopt;
    }
  }
  const auto max_query_length = max_query_length_.load(std::memory_order_acquire);

  auto boolean_mode = ParseHttpQueryMode(body);
  if (!boolean_mode) {
    SendError(res, boolean_mode.error());
    return std::nullopt;
  }

  auto base_query = ParseHttpQuery(command, ExtractRouteTableKey(req), /*facet_column=*/"", query_text, *boolean_mode,
                                   max_query_length);
  if (!base_query) {
    SendError(res, base_query.error());
    return std::nullopt;
  }
  query::Query parsed_query = std::move(*base_query);

  if (!ApplyHttpQueryOptions(body, res, parsed_query, apply_pagination, apply_pagination)) {
    return std::nullopt;
  }

  return BindHttpQuery(std::move(parsed_query), res);
}

std::optional<HttpServer::PreparedHttpQuery> HttpServer::PrepareHttpFacetQuery(const httplib::Request& req,
                                                                               httplib::Response& res) {
  const auto parsed_body = ParseHttpJsonRequest(req, res);
  if (!parsed_body) {
    return std::nullopt;
  }
  const json& body = *parsed_body;

  if (!body.contains("column")) {
    SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Missing required field: column"));
    return std::nullopt;
  }
  if (!body["column"].is_string()) {
    SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Field 'column' must be a string"));
    return std::nullopt;
  }

  if (body.contains("q") && !body["q"].is_string()) {
    SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Field 'q' must be a string"));
    return std::nullopt;
  }

  static constexpr std::array<std::string_view, 3> kFacetRejectedFields = {"sort", "highlight", "fuzzy"};
  for (const auto field : kFacetRejectedFields) {
    if (body.contains(std::string(field))) {
      SendError(
          res, MakeError(ErrorCode::kQuerySyntaxError, "Field '" + std::string(field) + "' is not supported by FACET"));
      return std::nullopt;
    }
  }

  const std::string column = body["column"].get<std::string>();
  if (!query::QueryParser::IsSafeColumnName(column)) {
    SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Invalid facet column"));
    return std::nullopt;
  }

  auto boolean_mode = ParseHttpQueryMode(body);
  if (!boolean_mode) {
    SendError(res, boolean_mode.error());
    return std::nullopt;
  }

  std::string query_text;
  if (body.contains("q")) {
    query_text = body["q"].get<std::string>();
    if (!ValidateHttpQueryText(query_text, res)) {
      return std::nullopt;
    }
  }
  auto base_query = ParseHttpQuery("FACET", ExtractRouteTableKey(req), column, query_text, *boolean_mode,
                                   max_query_length_.load(std::memory_order_acquire));
  if (!base_query) {
    SendError(res, base_query.error());
    return std::nullopt;
  }
  query::Query parsed_query = std::move(*base_query);

  if (!ApplyHttpQueryOptions(body, res, parsed_query, /*apply_pagination=*/true,
                             /*apply_ranked_options=*/false)) {
    return std::nullopt;
  }

  return BindHttpQuery(std::move(parsed_query), res);
}

void HttpServer::HandleSearch(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  auto prepared = PrepareHttpSearchQuery(req, res, "SEARCH", /*apply_pagination=*/true);
  if (!prepared) {
    return;
  }
  auto* table_ctx = prepared->table_ctx;
  auto* current_doc_store = table_ctx->doc_store.get();
  auto& query_ref = prepared->query;
  auto* query = &query_ref;

  // Build pipeline parameters via the shared helper. SEARCH attaches BM25
  // stats so the pipeline can score `_score` sorts; COUNT does not.
  auto params = search_pipeline::BuildPipelineParamsFromContext(*table_ctx, full_config_, cache_manager_,
                                                                SearchHandler::GetFilterThreshold(),
                                                                /*attach_bm25_stats=*/true);

  // Execute the unified search pipeline
  auto pipeline_output = search_pipeline::ExecuteFullPipeline(*query, params);
  if (!pipeline_output) {
    SendError(res, pipeline_output.error());
    return;
  }

  auto& output = *pipeline_output;
  auto total_count = static_cast<size_t>(output.total_matched);
  auto topn = search_pipeline::ApplySearchTopNOptimization(
      *query, params.current_index, params.current_doc_store, full_config_, output.term_infos, output.all_search_terms,
      output.semantics_reproducible_by_single_term_ngram_and, output.cache_hit, params.primary_key_column,
      output.results, params.synonym_dict);
  if (topn.applicable) {
    total_count = topn.total_results;
  }

  // Checked before the page is ordered, as on TCP.
  if (query->highlight.has_value() && !current_doc_store->IsStoreTextsEnabled()) {
    SendError(res, MakeError(ErrorCode::kNotImplemented,
                             "HIGHLIGHT requires normalized text in the document store. memory.verify_text "
                             "controls substring post-filtering only; it does not enable text retention."));
    return;
  }

  auto sorted_result = search_pipeline::SortAndPaginateResults(
      *query, output, BuildRelevanceSortParams(*table_ctx, full_config_), params.primary_key_column);
  if (!sorted_result.has_value()) {
    SendError(res, sorted_result.error());
    return;
  }
  auto sorted_results = std::move(sorted_result.value());

  // Build JSON response
  json response;
  response["count"] = total_count;
  response["limit"] = query->limit;
  response["offset"] = query->offset;

  json results_array = json::array();
  auto docs = current_doc_store->GetDocumentsBatch(sorted_results);
  std::vector<std::string> highlight_snippets;
  if (query->highlight.has_value()) {
    highlight_snippets = search_pipeline::GenerateHighlightSnippets(*query, output.all_search_terms, sorted_results,
                                                                    table_ctx->index.get(), current_doc_store,
                                                                    table_ctx->synonym_dict.get());
  }
  for (size_t i = 0; i < docs.size(); ++i) {
    if (docs[i]) {
      json doc_obj;
      doc_obj["primary_key"] = docs[i]->primary_key;

      if (!docs[i]->filters.empty()) {
        doc_obj["filters"] = FilterMapToJson(docs[i]->filters);
      }

      if (i < highlight_snippets.size()) {
        doc_obj["highlight"] = highlight_snippets[i];
      }

      results_array.push_back(std::move(doc_obj));
    }
  }
  response["results"] = std::move(results_array);

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleCount(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  auto prepared = PrepareHttpSearchQuery(req, res, "COUNT", /*apply_pagination=*/false);
  if (!prepared) {
    return;
  }
  auto* table_ctx = prepared->table_ctx;
  auto& query_ref = prepared->query;
  auto* query = &query_ref;

  // COUNT does not need BM25 stats (no `_score` sort), so leave them off.
  auto params = search_pipeline::BuildPipelineParamsFromContext(*table_ctx, full_config_, cache_manager_,
                                                                SearchHandler::GetFilterThreshold(),
                                                                /*attach_bm25_stats=*/false);

  // Execute the unified search pipeline
  auto pipeline_output = search_pipeline::ExecuteFullPipeline(*query, params);
  if (!pipeline_output) {
    SendError(res, pipeline_output.error());
    return;
  }

  // Build JSON response - just return count
  json response;
  response["count"] = pipeline_output->total_matched;

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleFacet(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  auto prepared = PrepareHttpFacetQuery(req, res);
  if (!prepared) {
    return;
  }

  auto* table_ctx = prepared->table_ctx;
  auto& query_ref = prepared->query;
  auto* query = &query_ref;
  auto params = search_pipeline::BuildFacetPipelineParamsFromContext(*table_ctx, full_config_, cache_manager_,
                                                                     SearchHandler::GetFilterThreshold());
  params.load_in_progress = [this]() { return loading_ != nullptr && loading_->load(std::memory_order_acquire); };
  auto facet_output = search_pipeline::ExecuteFacetPipeline(*query, params);
  if (!facet_output) {
    SendError(res, facet_output.error());
    return;
  }

  json facets = json::array();
  for (auto& [serialized, count] : facet_output->value_counts) {
    facets.push_back({
        {"value", storage::FilterIndex::DeserializeToDisplayString(serialized)},
        {"count", count},
    });
  }

  json response;
  response["column"] = query->facet_column;
  response["count"] = facets.size();
  response["total_count"] = facet_output->total_values;
  response["facets"] = std::move(facets);

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleGet(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  // The route itself is the whole parse, so the command counts before the table is resolved.
  RecordCommand(query::QueryType::GET);
  const std::string primary_key = ExtractRoutePrimaryKey(req);
  const auto table = AcquireHttpTable(ExtractRouteTableKey(req), res);
  if (!table) {
    return;
  }
  auto* current_doc_store = table->table_ctx->doc_store.get();

  auto doc_id = current_doc_store->GetDocId(primary_key);
  if (!doc_id.has_value()) {
    SendError(res, MakeError(ErrorCode::kIndexDocumentNotFound, "Document not found"));
    return;
  }

  auto doc = current_doc_store->GetDocument(*doc_id);
  if (!doc) {
    SendError(res, MakeError(ErrorCode::kIndexDocumentNotFound, "Document not found"));
    return;
  }

  // Build JSON response
  json response;
  response["primary_key"] = doc->primary_key;

  if (!doc->filters.empty()) {
    response["filters"] = FilterMapToJson(doc->filters);
  }

  SendJson(res, kHttpOk, response);
}

}  // namespace mygramdb::server
