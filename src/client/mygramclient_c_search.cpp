/**
 * @file mygramclient_c_search.cpp
 * @brief SEARCH, COUNT and FACET of the C API: options, calls, results and their free functions
 */

// NOLINTBEGIN(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)

#include <cstdlib>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "client/mygramclient.h"
#include "client/mygramclient_c.h"
#include "client/mygramclient_c_internal.h"

using namespace mygramdb::client;
using namespace mygramdb::client::internal;

/**
 * @brief Convert a C string array (char* const*) into std::vector<std::string>.
 *
 * Defensively skips NULL pointer entries. Returns an empty vector when @p arr
 * is NULL or @p count is zero.
 */
static std::vector<std::string> CArrayToVector(const char* const* arr, size_t count) {
  std::vector<std::string> result;
  if (arr == nullptr || count == 0) {
    return result;
  }
  result.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    if (arr[i] != nullptr) {
      result.emplace_back(arr[i]);
    }
  }
  return result;
}

static bool CArrayContainsNull(const char* const* arr, size_t count) {
  if (arr == nullptr) {
    return count != 0;
  }
  for (size_t i = 0; i < count; ++i) {
    if (arr[i] == nullptr) {
      return true;
    }
  }
  return false;
}

static bool CFilterArraysContainNull(const char* const* keys, const char* const* values, size_t count) {
  return CArrayContainsNull(keys, count) || CArrayContainsNull(values, count);
}

/**
 * @brief Convert paired C key/value arrays into a vector of pairs.
 *
 * Skips entries where either key or value is NULL. Returns an empty vector
 * when @p count is zero or either array pointer is NULL.
 */
static std::vector<std::pair<std::string, std::string>> CFilterArraysToVector(const char* const* keys,
                                                                              const char* const* values, size_t count) {
  std::vector<std::pair<std::string, std::string>> result;
  if (keys == nullptr || values == nullptr || count == 0) {
    return result;
  }
  result.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    if (keys[i] != nullptr && values[i] != nullptr) {
      result.emplace_back(keys[i], values[i]);
    }
  }
  return result;
}

/// Map a C query mode; false for a value outside the enum.
static bool ToQueryMode(MygramQueryMode_C mode, QueryMode* out) {
  switch (mode) {
    case MYGRAM_QUERY_LITERAL:
      *out = QueryMode::kLiteral;
      return true;
    case MYGRAM_QUERY_BOOLEAN:
      *out = QueryMode::kBoolean;
      return true;
    case MYGRAM_QUERY_MATCH_ALL:
      *out = QueryMode::kMatchAll;
      return true;
  }
  return false;
}

/// Convert typed C filters; false for a NULL key, an unknown operator, or a NULL value on a value-taking operator.
static bool ToFilterConditions(const MygramFilter_C* filters, size_t count, std::vector<FilterCondition>* out) {
  out->reserve(count);
  for (size_t i = 0; i < count; ++i) {
    const auto& filter = filters[i];
    if (filter.key == nullptr || filter.op < MYGRAM_FILTER_EQ || filter.op > MYGRAM_FILTER_IS_NOT_NULL) {
      return false;
    }
    const bool takes_value = filter.op != MYGRAM_FILTER_IS_NULL && filter.op != MYGRAM_FILTER_IS_NOT_NULL;
    if (takes_value && filter.value == nullptr) {
      return false;
    }
    out->push_back({filter.key, static_cast<FilterOp>(filter.op), filter.value != nullptr ? filter.value : ""});
  }
  return true;
}

static_assert(static_cast<int>(MYGRAM_FILTER_EQ) == static_cast<int>(FilterOp::kEqual));
static_assert(static_cast<int>(MYGRAM_FILTER_NE) == static_cast<int>(FilterOp::kNotEqual));
static_assert(static_cast<int>(MYGRAM_FILTER_GT) == static_cast<int>(FilterOp::kGreaterThan));
static_assert(static_cast<int>(MYGRAM_FILTER_GTE) == static_cast<int>(FilterOp::kGreaterThanOrEqual));
static_assert(static_cast<int>(MYGRAM_FILTER_LT) == static_cast<int>(FilterOp::kLessThan));
static_assert(static_cast<int>(MYGRAM_FILTER_LTE) == static_cast<int>(FilterOp::kLessThanOrEqual));
static_assert(static_cast<int>(MYGRAM_FILTER_IS_NULL) == static_cast<int>(FilterOp::kIsNull));
static_assert(static_cast<int>(MYGRAM_FILTER_IS_NOT_NULL) == static_cast<int>(FilterOp::kIsNotNull));
static_assert(static_cast<int>(MYGRAM_QUERY_LITERAL) == static_cast<int>(QueryMode::kLiteral));
static_assert(static_cast<int>(MYGRAM_QUERY_BOOLEAN) == static_cast<int>(QueryMode::kBoolean));
static_assert(static_cast<int>(MYGRAM_QUERY_MATCH_ALL) == static_cast<int>(QueryMode::kMatchAll));

/// Resolve the query mode and text; @p mode is null when the caller's struct predates the field.
/// @return 0 with @p mode_out and @p query_out set, or -1 with the error recorded
static int ResolveQuery(MygramClient_C* client, const char* query, const MygramQueryMode_C* mode, QueryMode* mode_out,
                        const char** query_out) {
  if (mode != nullptr && !ToQueryMode(*mode, mode_out)) {
    return invalid_argument(client, "Invalid argument: query_mode must be literal, boolean or match-all");
  }
  if (query == nullptr && *mode_out != QueryMode::kMatchAll) {
    return invalid_argument(client, "Invalid argument: query must not be NULL unless query_mode is match-all");
  }
  *query_out = query != nullptr ? query : "";
  return 0;
}

/// The term and filter arrays of a versioned options struct; fields the struct predates are empty.
struct OptionArrays {
  const char* const* and_terms = nullptr;
  size_t and_count = 0;
  const char* const* not_terms = nullptr;
  size_t not_count = 0;
  const MygramFilter_C* filters = nullptr;
  size_t filter_count = 0;
};

/// Read and validate the optional arrays of @p options (MygramSearchOptions_C or MygramCountOptions_C).
/// @return 0 with @p out set, or -1 with the error recorded
template <typename Options>
static int ResolveOptionArrays(MygramClient_C* client, const Options& options, OptionArrays* out) {
  const auto field_available = [&options](size_t offset, size_t size) {
    return V2FieldAvailable(options.struct_size, offset, size);
  };
  const bool has_and = field_available(offsetof(Options, and_count), sizeof(options.and_count));
  const bool has_not = field_available(offsetof(Options, not_count), sizeof(options.not_count));
  const bool has_filters = field_available(offsetof(Options, filter_count), sizeof(options.filter_count));
  if ((has_and && options.and_count > 0 && options.and_terms == nullptr) ||
      (has_not && options.not_count > 0 && options.not_terms == nullptr) ||
      (has_filters && options.filter_count > 0 && options.filters == nullptr)) {
    return invalid_argument(client, "Invalid argument: option array is NULL while its count is non-zero");
  }
  out->and_terms = has_and ? options.and_terms : nullptr;
  out->and_count = out->and_terms != nullptr ? options.and_count : 0;
  out->not_terms = has_not ? options.not_terms : nullptr;
  out->not_count = out->not_terms != nullptr ? options.not_count : 0;
  out->filters = has_filters ? options.filters : nullptr;
  out->filter_count = out->filters != nullptr ? options.filter_count : 0;
  if (CArrayContainsNull(out->and_terms, out->and_count) || CArrayContainsNull(out->not_terms, out->not_count)) {
    return invalid_argument(client, "Invalid argument: option term arrays must not contain NULL");
  }
  return 0;
}

// Each function is written as name_impl; the exported name wraps it in the exception guard below.
namespace {

#define mygramclient_search mygramclient_search_impl
#define mygramclient_search_raw mygramclient_search_raw_impl
#define mygramclient_search_with_highlights mygramclient_search_with_highlights_impl
#define mygramclient_search_raw_with_highlights mygramclient_search_raw_with_highlights_impl
#define mygramclient_search_with_options mygramclient_search_with_options_impl
#define mygramclient_search_with_highlights_advanced mygramclient_search_with_highlights_advanced_impl
#define mygramclient_search_advanced mygramclient_search_advanced_impl
#define mygramclient_count mygramclient_count_impl
#define mygramclient_count_advanced mygramclient_count_advanced_impl
#define mygramclient_count_with_options mygramclient_count_with_options_impl
#define mygramclient_facet mygramclient_facet_impl
#define mygramclient_facet_paged mygramclient_facet_paged_impl
#define mygramclient_facet_advanced mygramclient_facet_advanced_impl
#define mygramclient_facet_advanced_paged mygramclient_facet_advanced_paged_impl
#define mygramclient_free_search_result mygramclient_free_search_result_impl
#define mygramclient_free_search_result_with_highlights mygramclient_free_search_result_with_highlights_impl
#define mygramclient_free_facet_result mygramclient_free_facet_result_impl

int mygramclient_search_advanced_impl(MygramClient_C* client, const char* table, const char* query, uint32_t limit,
                                      uint32_t offset, const char** and_terms, size_t and_count, const char** not_terms,
                                      size_t not_count, const char** filter_keys, const char** filter_values,
                                      size_t filter_count, const char* sort_column, int sort_desc,
                                      MygramSearchResult_C** result);
int mygramclient_search_with_highlights_advanced_impl(MygramClient_C* client, const char* table, const char* query,
                                                      uint32_t limit, uint32_t offset, const char** and_terms,
                                                      size_t and_count, const char** not_terms, size_t not_count,
                                                      const char** filter_keys, const char** filter_values,
                                                      size_t filter_count, const char* sort_column, int sort_desc,
                                                      MygramSearchResultWithHighlights_C** result);
int mygramclient_count_advanced_impl(MygramClient_C* client, const char* table, const char* query,
                                     const char** and_terms, size_t and_count, const char** not_terms, size_t not_count,
                                     const char** filter_keys, const char** filter_values, size_t filter_count,
                                     uint64_t* count);
int mygramclient_count_with_options_impl(MygramClient_C* client, const char* table, const char* query,
                                         const MygramCountOptions_C* options, uint64_t* out_count);
int mygramclient_facet_paged_impl(MygramClient_C* client, const char* table, const char* column, const char* query,
                                  uint32_t limit, uint32_t offset, MygramFacetResult_C** result);
int mygramclient_facet_advanced_impl(MygramClient_C* client, const char* table, const char* column, const char* query,
                                     uint32_t limit, const char** and_terms, size_t and_count, const char** not_terms,
                                     size_t not_count, const char** filter_keys, const char** filter_values,
                                     size_t filter_count, MygramFacetResult_C** result);
int mygramclient_facet_advanced_paged_impl(MygramClient_C* client, const char* table, const char* column,
                                           const char* query, uint32_t limit, uint32_t offset, const char** and_terms,
                                           size_t and_count, const char** not_terms, size_t not_count,
                                           const char** filter_keys, const char** filter_values, size_t filter_count,
                                           MygramFacetResult_C** result);

static bool CopySearchResponseStrings(MygramClient_C* client, const SearchResponse& response, char**& primary_keys,
                                      char*** snippets) {
  primary_keys = nullptr;
  if (snippets != nullptr) {
    *snippets = nullptr;
  }
  if (response.results.empty()) {
    return true;
  }

  primary_keys = static_cast<char**>(calloc(response.results.size(), sizeof(char*)));
  if (primary_keys == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return false;
  }
  if (snippets != nullptr) {
    *snippets = static_cast<char**>(calloc(response.results.size(), sizeof(char*)));
    if (*snippets == nullptr) {
      free(primary_keys);
      primary_keys = nullptr;
      set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
      return false;
    }
  }

  for (size_t index = 0; index < response.results.size(); ++index) {
    primary_keys[index] = strdup_safe(response.results[index].primary_key);
    if (snippets != nullptr) {
      (*snippets)[index] = strdup_safe(response.results[index].snippet);
    }
    if (primary_keys[index] == nullptr || (snippets != nullptr && (*snippets)[index] == nullptr)) {
      free_c_string_array(primary_keys, response.results.size());
      primary_keys = nullptr;
      if (snippets != nullptr) {
        free_c_string_array(*snippets, response.results.size());
        *snippets = nullptr;
      }
      set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
      return false;
    }
  }
  return true;
}

static int CopySearchResult(MygramClient_C* client, const SearchResponse& response, MygramSearchResult_C** result) {
  *result = nullptr;
  std::unique_ptr<MygramSearchResult_C, decltype(&std::free)> result_c(
      static_cast<MygramSearchResult_C*>(calloc(1, sizeof(MygramSearchResult_C))), &std::free);
  if (result_c == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  result_c->count = response.results.size();
  result_c->total_count = response.total_count;
  if (!CopySearchResponseStrings(client, response, result_c->primary_keys, nullptr)) {
    return -1;
  }
  *result = result_c.release();
  clear_last_error(client);
  return 0;
}

static int CopyHighlightedSearchResult(MygramClient_C* client, const SearchResponse& response,
                                       MygramSearchResultWithHighlights_C** result) {
  *result = nullptr;
  std::unique_ptr<MygramSearchResultWithHighlights_C, decltype(&std::free)> result_c(
      static_cast<MygramSearchResultWithHighlights_C*>(calloc(1, sizeof(MygramSearchResultWithHighlights_C))),
      &std::free);
  if (result_c == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }
  result_c->count = response.results.size();
  result_c->total_count = response.total_count;
  if (!CopySearchResponseStrings(client, response, result_c->primary_keys, &result_c->snippets)) {
    return -1;
  }
  *result = result_c.release();
  clear_last_error(client);
  return 0;
}

int mygramclient_search(MygramClient_C* client, const char* table, const char* query, uint32_t limit, uint32_t offset,
                        MygramSearchResult_C** result) {
  return mygramclient_search_advanced(client, table, query, limit, offset, nullptr, 0, nullptr, 0, nullptr, nullptr, 0,
                                      nullptr, 1, result);  // Default sort_desc = 1 (descending)
}

int mygramclient_search_raw(MygramClient_C* client, const char* table, const char* raw_query, uint32_t limit,
                            uint32_t offset, MygramSearchResult_C** result) {
  if (result != nullptr) {
    *result = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || raw_query == nullptr || result == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, raw_query, and result must not be NULL");
  }
  auto response = client->client->SearchRaw(table, raw_query, limit, offset);
  if (!response) {
    set_last_error(client, response.error());
    return -1;
  }
  return CopySearchResult(client, *response, result);
}

int mygramclient_search_with_highlights(MygramClient_C* client, const char* table, const char* query, uint32_t limit,
                                        uint32_t offset, MygramSearchResultWithHighlights_C** result) {
  return mygramclient_search_with_highlights_advanced(client, table, query, limit, offset, nullptr, 0, nullptr, 0,
                                                      nullptr, nullptr, 0, nullptr, 1, result);
}

int mygramclient_search_raw_with_highlights(MygramClient_C* client, const char* table, const char* raw_query,
                                            uint32_t limit, uint32_t offset,
                                            MygramSearchResultWithHighlights_C** result) {
  if (result != nullptr) {
    *result = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || raw_query == nullptr || result == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, raw_query, and result must not be NULL");
  }
  auto response = client->client->SearchRawWithHighlights(table, raw_query, limit, offset);
  if (!response) {
    set_last_error(client, response.error());
    return -1;
  }
  return CopyHighlightedSearchResult(client, *response, result);
}

int mygramclient_search_with_options(MygramClient_C* client, const char* table, const char* query,
                                     const MygramSearchOptions_C* options,
                                     MygramSearchResultWithHighlights_C** result) {
  if (result != nullptr) {
    *result = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || options == nullptr || result == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, options, and result must not be NULL");
  }
  constexpr size_t kMinimumSize = offsetof(MygramSearchOptions_C, offset) + sizeof(uint32_t);
  if (options->struct_size < kMinimumSize) {
    return invalid_argument(client, "Invalid argument: search options struct_size is too small");
  }

  OptionArrays arrays;
  if (ResolveOptionArrays(client, *options, &arrays) != 0) {
    return -1;
  }
  const auto field_available = [options](size_t offset, size_t size) {
    return V2FieldAvailable(options->struct_size, offset, size);
  };

  SearchOptions cpp_options;
  cpp_options.limit = options->limit;
  cpp_options.offset = options->offset;
  cpp_options.and_terms = CArrayToVector(arrays.and_terms, arrays.and_count);
  cpp_options.not_terms = CArrayToVector(arrays.not_terms, arrays.not_count);
  if (field_available(offsetof(MygramSearchOptions_C, sort_column), sizeof(options->sort_column)) &&
      options->sort_column != nullptr) {
    cpp_options.sort_column = options->sort_column;
  }
  if (field_available(offsetof(MygramSearchOptions_C, sort_desc), sizeof(options->sort_desc))) {
    cpp_options.sort_desc = options->sort_desc >= 0;
  }
  if (field_available(offsetof(MygramSearchOptions_C, fuzzy_distance), sizeof(options->fuzzy_distance)) &&
      options->fuzzy_distance != 0) {
    cpp_options.fuzzy_distance = options->fuzzy_distance;
  }
  if (field_available(offsetof(MygramSearchOptions_C, highlight), sizeof(options->highlight)) &&
      options->highlight != 0) {
    HighlightOptions highlight;
    if (field_available(offsetof(MygramSearchOptions_C, highlight_open_tag), sizeof(options->highlight_open_tag)) &&
        options->highlight_open_tag != nullptr) {
      highlight.open_tag = options->highlight_open_tag;
    }
    if (field_available(offsetof(MygramSearchOptions_C, highlight_close_tag), sizeof(options->highlight_close_tag)) &&
        options->highlight_close_tag != nullptr) {
      highlight.close_tag = options->highlight_close_tag;
    }
    if (field_available(offsetof(MygramSearchOptions_C, highlight_snippet_length),
                        sizeof(options->highlight_snippet_length))) {
      highlight.snippet_length = options->highlight_snippet_length;
    }
    if (field_available(offsetof(MygramSearchOptions_C, highlight_max_fragments),
                        sizeof(options->highlight_max_fragments))) {
      highlight.max_fragments = options->highlight_max_fragments;
    }
    cpp_options.highlight = std::move(highlight);
  }
  const char* query_text = nullptr;
  const bool has_mode = field_available(offsetof(MygramSearchOptions_C, query_mode), sizeof(options->query_mode));
  if (ResolveQuery(client, query, has_mode ? &options->query_mode : nullptr, &cpp_options.query_mode, &query_text) !=
      0) {
    return -1;
  }
  if (!ToFilterConditions(arrays.filters, arrays.filter_count, &cpp_options.filters)) {
    return invalid_argument(client, "Invalid argument: malformed typed filter");
  }

  auto response = client->client->Search(table, query_text, cpp_options);
  if (!response) {
    set_last_error(client, response.error());
    return -1;
  }
  return CopyHighlightedSearchResult(client, *response, result);
}

int mygramclient_search_with_highlights_advanced(MygramClient_C* client, const char* table, const char* query,
                                                 uint32_t limit, uint32_t offset, const char** and_terms,
                                                 size_t and_count, const char** not_terms, size_t not_count,
                                                 const char** filter_keys, const char** filter_values,
                                                 size_t filter_count, const char* sort_column, int sort_desc,
                                                 MygramSearchResultWithHighlights_C** result) {
  if (result != nullptr) {
    *result = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || query == nullptr || result == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, query, and result must not be NULL");
  }

  if (and_count > 0 && and_terms == nullptr) {
    set_last_error(client, "Invalid argument: and_terms is NULL but and_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (not_count > 0 && not_terms == nullptr) {
    set_last_error(client, "Invalid argument: not_terms is NULL but not_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (filter_count > 0 && (filter_keys == nullptr || filter_values == nullptr)) {
    set_last_error(client, "Invalid argument: filter_keys or filter_values is NULL but filter_count > 0",
                   ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (CArrayContainsNull(and_terms, and_count) || CArrayContainsNull(not_terms, not_count) ||
      CFilterArraysContainNull(filter_keys, filter_values, filter_count)) {
    return invalid_argument(client, "Invalid argument: term and filter arrays must not contain NULL");
  }

  auto and_terms_vec = CArrayToVector(and_terms, and_count);
  auto not_terms_vec = CArrayToVector(not_terms, not_count);
  auto filters_vec = CFilterArraysToVector(filter_keys, filter_values, filter_count);
  std::string sort_column_str = sort_column != nullptr ? sort_column : "";

  auto search_result = client->client->SearchWithHighlights(table, query, limit, offset, and_terms_vec, not_terms_vec,
                                                            filters_vec, sort_column_str, sort_desc != 0);
  if (!search_result) {
    set_last_error(client, search_result.error());
    return -1;
  }

  return CopyHighlightedSearchResult(client, *search_result, result);
}

int mygramclient_search_advanced(MygramClient_C* client, const char* table, const char* query, uint32_t limit,
                                 uint32_t offset, const char** and_terms, size_t and_count, const char** not_terms,
                                 size_t not_count, const char** filter_keys, const char** filter_values,
                                 size_t filter_count, const char* sort_column, int sort_desc,
                                 MygramSearchResult_C** result) {
  if (result != nullptr) {
    *result = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || query == nullptr || result == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, query, and result must not be NULL");
  }

  // Reject the (count > 0, ptr == nullptr) combination for each array argument.
  // Without this guard, the conversion loops below dereference a NULL pointer.
  if (and_count > 0 && and_terms == nullptr) {
    set_last_error(client, "Invalid argument: and_terms is NULL but and_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (not_count > 0 && not_terms == nullptr) {
    set_last_error(client, "Invalid argument: not_terms is NULL but not_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (filter_count > 0 && (filter_keys == nullptr || filter_values == nullptr)) {
    set_last_error(client, "Invalid argument: filter_keys or filter_values is NULL but filter_count > 0",
                   ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (CArrayContainsNull(and_terms, and_count) || CArrayContainsNull(not_terms, not_count) ||
      CFilterArraysContainNull(filter_keys, filter_values, filter_count)) {
    return invalid_argument(client, "Invalid argument: term and filter arrays must not contain NULL");
  }

  // Convert C arrays to C++ vectors
  auto and_terms_vec = CArrayToVector(and_terms, and_count);
  auto not_terms_vec = CArrayToVector(not_terms, not_count);
  auto filters_vec = CFilterArraysToVector(filter_keys, filter_values, filter_count);

  std::string sort_column_str = sort_column != nullptr ? sort_column : "";

  auto search_result = client->client->Search(table, query, limit, offset, and_terms_vec, not_terms_vec, filters_vec,
                                              sort_column_str, sort_desc != 0);

  if (!search_result) {
    set_last_error(client, search_result.error());
    return -1;
  }

  return CopySearchResult(client, *search_result, result);
}

int mygramclient_count(MygramClient_C* client, const char* table, const char* query, uint64_t* count) {
  return mygramclient_count_advanced(client, table, query, nullptr, 0, nullptr, 0, nullptr, nullptr, 0, count);
}

int mygramclient_count_advanced(MygramClient_C* client, const char* table, const char* query, const char** and_terms,
                                size_t and_count, const char** not_terms, size_t not_count, const char** filter_keys,
                                const char** filter_values, size_t filter_count, uint64_t* count) {
  if (count != nullptr) {
    *count = 0;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || query == nullptr || count == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, query, and count must not be NULL");
  }

  // Reject the (count > 0, ptr == nullptr) combination for each array argument.
  if (and_count > 0 && and_terms == nullptr) {
    set_last_error(client, "Invalid argument: and_terms is NULL but and_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (not_count > 0 && not_terms == nullptr) {
    set_last_error(client, "Invalid argument: not_terms is NULL but not_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (filter_count > 0 && (filter_keys == nullptr || filter_values == nullptr)) {
    set_last_error(client, "Invalid argument: filter_keys or filter_values is NULL but filter_count > 0",
                   ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (CArrayContainsNull(and_terms, and_count) || CArrayContainsNull(not_terms, not_count) ||
      CFilterArraysContainNull(filter_keys, filter_values, filter_count)) {
    return invalid_argument(client, "Invalid argument: term and filter arrays must not contain NULL");
  }

  std::vector<MygramFilter_C> typed_filters(filter_count);
  for (size_t i = 0; i < filter_count; ++i) {
    typed_filters[i] = {filter_keys[i], MYGRAM_FILTER_EQ, filter_values[i]};
  }
  MygramCountOptions_C options = {};
  options.struct_size = sizeof(options);
  options.query_mode = MYGRAM_QUERY_LITERAL;
  options.and_terms = and_terms;
  options.and_count = and_count;
  options.not_terms = not_terms;
  options.not_count = not_count;
  options.filters = typed_filters.data();
  options.filter_count = filter_count;
  return mygramclient_count_with_options(client, table, query, &options, count);
}

int mygramclient_count_with_options(MygramClient_C* client, const char* table, const char* query,
                                    const MygramCountOptions_C* options, uint64_t* out_count) {
  if (out_count != nullptr) {
    *out_count = 0;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || options == nullptr ||
      out_count == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, options, and out_count must not be NULL");
  }
  constexpr size_t kMinimumSize = offsetof(MygramCountOptions_C, query_mode) + sizeof(MygramQueryMode_C);
  if (options->struct_size < kMinimumSize) {
    return invalid_argument(client, "Invalid argument: count options struct_size is too small");
  }

  CountOptions cpp_options;
  const char* query_text = nullptr;
  if (ResolveQuery(client, query, &options->query_mode, &cpp_options.query_mode, &query_text) != 0) {
    return -1;
  }
  OptionArrays arrays;
  if (ResolveOptionArrays(client, *options, &arrays) != 0) {
    return -1;
  }
  cpp_options.and_terms = CArrayToVector(arrays.and_terms, arrays.and_count);
  cpp_options.not_terms = CArrayToVector(arrays.not_terms, arrays.not_count);
  if (!ToFilterConditions(arrays.filters, arrays.filter_count, &cpp_options.filters)) {
    return invalid_argument(client, "Invalid argument: malformed typed filter");
  }

  auto count_result = client->client->Count(table, query_text, cpp_options);
  if (!count_result) {
    set_last_error(client, count_result.error());
    return -1;
  }
  *out_count = count_result->count;
  clear_last_error(client);
  return 0;
}

int mygramclient_facet(MygramClient_C* client, const char* table, const char* column, const char* query, uint32_t limit,
                       MygramFacetResult_C** result) {
  return mygramclient_facet_paged(client, table, column, query, limit, 0, result);
}

int mygramclient_facet_paged(MygramClient_C* client, const char* table, const char* column, const char* query,
                             uint32_t limit, uint32_t offset, MygramFacetResult_C** result) {
  return mygramclient_facet_advanced_paged(client, table, column, query, limit, offset, nullptr, 0, nullptr, 0, nullptr,
                                           nullptr, 0, result);
}

int mygramclient_facet_advanced(MygramClient_C* client, const char* table, const char* column, const char* query,
                                uint32_t limit, const char** and_terms, size_t and_count, const char** not_terms,
                                size_t not_count, const char** filter_keys, const char** filter_values,
                                size_t filter_count, MygramFacetResult_C** result) {
  return mygramclient_facet_advanced_paged(client, table, column, query, limit, 0, and_terms, and_count, not_terms,
                                           not_count, filter_keys, filter_values, filter_count, result);
}

int mygramclient_facet_advanced_paged(MygramClient_C* client, const char* table, const char* column, const char* query,
                                      uint32_t limit, uint32_t offset, const char** and_terms, size_t and_count,
                                      const char** not_terms, size_t not_count, const char** filter_keys,
                                      const char** filter_values, size_t filter_count, MygramFacetResult_C** result) {
  if (result != nullptr) {
    *result = nullptr;
  }
  if (client == nullptr || client->client == nullptr || table == nullptr || column == nullptr || query == nullptr ||
      result == nullptr) {
    return invalid_argument(client, "Invalid argument: client, table, column, query, and result must not be NULL");
  }

  if (and_count > 0 && and_terms == nullptr) {
    set_last_error(client, "Invalid argument: and_terms is NULL but and_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (not_count > 0 && not_terms == nullptr) {
    set_last_error(client, "Invalid argument: not_terms is NULL but not_count > 0", ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (filter_count > 0 && (filter_keys == nullptr || filter_values == nullptr)) {
    set_last_error(client, "Invalid argument: filter_keys or filter_values is NULL but filter_count > 0",
                   ErrorCode::kClientInvalidArgument);
    return -1;
  }
  if (CArrayContainsNull(and_terms, and_count) || CArrayContainsNull(not_terms, not_count) ||
      CFilterArraysContainNull(filter_keys, filter_values, filter_count)) {
    return invalid_argument(client, "Invalid argument: term and filter arrays must not contain NULL");
  }

  auto and_terms_vec = CArrayToVector(and_terms, and_count);
  auto not_terms_vec = CArrayToVector(not_terms, not_count);
  auto filters_vec = CFilterArraysToVector(filter_keys, filter_values, filter_count);

  auto facet_result =
      client->client->Facet(table, column, query, limit, and_terms_vec, not_terms_vec, filters_vec, offset);
  if (!facet_result) {
    set_last_error(client, facet_result.error());
    return -1;
  }

  const auto& resp = *facet_result;
  auto* result_c = static_cast<MygramFacetResult_C*>(malloc(sizeof(MygramFacetResult_C)));
  if (result_c == nullptr) {
    set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
    return -1;
  }

  result_c->count = resp.facets.size();
  result_c->total_count = resp.total_count;
  result_c->values = nullptr;
  result_c->counts = nullptr;

  if (!resp.facets.empty()) {
    result_c->values = static_cast<char**>(malloc(sizeof(char*) * resp.facets.size()));
    result_c->counts = static_cast<uint64_t*>(malloc(sizeof(uint64_t) * resp.facets.size()));
    if (result_c->values == nullptr || result_c->counts == nullptr) {
      free(result_c->values);
      free(result_c->counts);
      free(result_c);
      set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
      return -1;
    }
  }

  for (size_t i = 0; i < resp.facets.size(); ++i) {
    result_c->values[i] = strdup_safe(resp.facets[i].value);
    if (result_c->values[i] == nullptr) {
      for (size_t j = 0; j < i; ++j) {
        free(result_c->values[j]);
      }
      free(result_c->values);
      free(result_c->counts);
      free(result_c);
      set_last_error(client, "Memory allocation failed", ErrorCode::kClientCommandFailed);
      return -1;
    }
    result_c->counts[i] = resp.facets[i].count;
  }

  *result = result_c;
  clear_last_error(client);
  return 0;
}

void mygramclient_free_search_result(MygramSearchResult_C* result) {
  if (result == nullptr) {
    return;
  }

  free_c_string_array(result->primary_keys, result->count);
  free(result);
}

void mygramclient_free_search_result_with_highlights(MygramSearchResultWithHighlights_C* result) {
  if (result == nullptr) {
    return;
  }

  free_c_string_array(result->primary_keys, result->count);
  free_c_string_array(result->snippets, result->count);
  free(result);
}

void mygramclient_free_facet_result(MygramFacetResult_C* result) {
  if (result == nullptr) {
    return;
  }

  free_c_string_array(result->values, result->count);
  free(result->counts);
  free(result);
}

}  // namespace

#undef mygramclient_search
#undef mygramclient_search_raw
#undef mygramclient_search_with_highlights
#undef mygramclient_search_raw_with_highlights
#undef mygramclient_search_with_options
#undef mygramclient_search_with_highlights_advanced
#undef mygramclient_search_advanced
#undef mygramclient_count
#undef mygramclient_count_advanced
#undef mygramclient_count_with_options
#undef mygramclient_facet
#undef mygramclient_facet_paged
#undef mygramclient_facet_advanced
#undef mygramclient_facet_advanced_paged
#undef mygramclient_free_search_result
#undef mygramclient_free_search_result_with_highlights
#undef mygramclient_free_facet_result

extern "C" {

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search, client, result, (client, table, query, limit, offset, result),
                                 MygramClient_C* client, const char* table, const char* query, uint32_t limit,
                                 uint32_t offset, MygramSearchResult_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search_raw, client, result,
                                 (client, table, raw_query, limit, offset, result), MygramClient_C* client,
                                 const char* table, const char* raw_query, uint32_t limit, uint32_t offset,
                                 MygramSearchResult_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search_with_highlights, client, result,
                                 (client, table, query, limit, offset, result), MygramClient_C* client,
                                 const char* table, const char* query, uint32_t limit, uint32_t offset,
                                 MygramSearchResultWithHighlights_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search_raw_with_highlights, client, result,
                                 (client, table, raw_query, limit, offset, result), MygramClient_C* client,
                                 const char* table, const char* raw_query, uint32_t limit, uint32_t offset,
                                 MygramSearchResultWithHighlights_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search_with_options, client, result,
                                 (client, table, query, options, result), MygramClient_C* client, const char* table,
                                 const char* query, const MygramSearchOptions_C* options,
                                 MygramSearchResultWithHighlights_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search_with_highlights_advanced, client, result,
                                 (client, table, query, limit, offset, and_terms, and_count, not_terms, not_count,
                                  filter_keys, filter_values, filter_count, sort_column, sort_desc, result),
                                 MygramClient_C* client, const char* table, const char* query, uint32_t limit,
                                 uint32_t offset, const char** and_terms, size_t and_count, const char** not_terms,
                                 size_t not_count, const char** filter_keys, const char** filter_values,
                                 size_t filter_count, const char* sort_column, int sort_desc,
                                 MygramSearchResultWithHighlights_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_search_advanced, client, result,
                                 (client, table, query, limit, offset, and_terms, and_count, not_terms, not_count,
                                  filter_keys, filter_values, filter_count, sort_column, sort_desc, result),
                                 MygramClient_C* client, const char* table, const char* query, uint32_t limit,
                                 uint32_t offset, const char** and_terms, size_t and_count, const char** not_terms,
                                 size_t not_count, const char** filter_keys, const char** filter_values,
                                 size_t filter_count, const char* sort_column, int sort_desc,
                                 MygramSearchResult_C** result)

int mygramclient_count(MygramClient_C* client, const char* table, const char* query, uint64_t* count) {
  if (count != nullptr) {
    *count = 0;
  }
  return c_api_guard(client, -1, [&]() { return mygramclient_count_impl(client, table, query, count); });
}

int mygramclient_count_advanced(MygramClient_C* client, const char* table, const char* query, const char** and_terms,
                                size_t and_count, const char** not_terms, size_t not_count, const char** filter_keys,
                                const char** filter_values, size_t filter_count, uint64_t* count) {
  if (count != nullptr) {
    *count = 0;
  }
  return c_api_guard(client, -1, [&]() {
    return mygramclient_count_advanced_impl(client, table, query, and_terms, and_count, not_terms, not_count,
                                            filter_keys, filter_values, filter_count, count);
  });
}

int mygramclient_count_with_options(MygramClient_C* client, const char* table, const char* query,
                                    const MygramCountOptions_C* options, uint64_t* out_count) {
  if (out_count != nullptr) {
    *out_count = 0;
  }
  return c_api_guard(client, -1,
                     [&]() { return mygramclient_count_with_options_impl(client, table, query, options, out_count); });
}

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_facet, client, result, (client, table, column, query, limit, result),
                                 MygramClient_C* client, const char* table, const char* column, const char* query,
                                 uint32_t limit, MygramFacetResult_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_facet_paged, client, result,
                                 (client, table, column, query, limit, offset, result), MygramClient_C* client,
                                 const char* table, const char* column, const char* query, uint32_t limit,
                                 uint32_t offset, MygramFacetResult_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_facet_advanced, client, result,
                                 (client, table, column, query, limit, and_terms, and_count, not_terms, not_count,
                                  filter_keys, filter_values, filter_count, result),
                                 MygramClient_C* client, const char* table, const char* column, const char* query,
                                 uint32_t limit, const char** and_terms, size_t and_count, const char** not_terms,
                                 size_t not_count, const char** filter_keys, const char** filter_values,
                                 size_t filter_count, MygramFacetResult_C** result)

DEFINE_C_INT_POINTER_OUT_WRAPPER(mygramclient_facet_advanced_paged, client, result,
                                 (client, table, column, query, limit, offset, and_terms, and_count, not_terms,
                                  not_count, filter_keys, filter_values, filter_count, result),
                                 MygramClient_C* client, const char* table, const char* column, const char* query,
                                 uint32_t limit, uint32_t offset, const char** and_terms, size_t and_count,
                                 const char** not_terms, size_t not_count, const char** filter_keys,
                                 const char** filter_values, size_t filter_count, MygramFacetResult_C** result)

void mygramclient_free_search_result(MygramSearchResult_C* result) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_search_result_impl(result); });
}

void mygramclient_free_search_result_with_highlights(MygramSearchResultWithHighlights_C* result) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_search_result_with_highlights_impl(result); });
}

void mygramclient_free_facet_result(MygramFacetResult_C* result) {
  c_api_guard_void(nullptr, [&]() { mygramclient_free_facet_result_impl(result); });
}

}  // extern "C"

// NOLINTEND(readability-identifier-naming, cppcoreguidelines-owning-memory,
// cppcoreguidelines-no-malloc, readability-implicit-bool-conversion)
