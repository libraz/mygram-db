/**
 * @file http_query_request.h
 * @brief Conversion of HTTP request bodies to queries, internal to the HTTP server
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>

#include "query/query_parser.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::server {

/// Whether "mode" asks for a boolean expression; an absent field means literal text.
mygram::utils::Expected<bool, mygram::utils::Error> ParseHttpQueryMode(const nlohmann::json& body);

mygram::utils::Expected<nlohmann::json, mygram::utils::Error> ParseHttpJsonBody(const std::string& text);

mygram::utils::Expected<query::Query, mygram::utils::Error> ParseHttpQuery(std::string_view command,
                                                                           const std::string& table_key,
                                                                           const std::string& facet_column,
                                                                           const std::string& text, bool boolean_mode,
                                                                           size_t max_query_length);

int64_t JsonIntegerSaturated(const nlohmann::json& value);

mygram::utils::Expected<void, mygram::utils::Error> ParseFiltersFromJson(const nlohmann::json& filters_json,
                                                                         query::Query& query);

mygram::utils::Expected<void, mygram::utils::Error> ParseSortFromJson(const nlohmann::json& sort_json,
                                                                      query::Query& query);

mygram::utils::Expected<void, mygram::utils::Error> ParseHighlightFromJson(const nlohmann::json& highlight_json,
                                                                           query::Query& query);

mygram::utils::Expected<void, mygram::utils::Error> ParseFuzzyFromJson(const nlohmann::json& fuzzy_json,
                                                                       query::Query& query);

}  // namespace mygramdb::server
