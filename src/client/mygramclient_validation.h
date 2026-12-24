/**
 * @file mygramclient_validation.h
 * @brief Checks of caller input before anything is sent; not installed
 */

#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/mygramclient.h"

// Hidden: the shared library must not export these.
#pragma GCC visibility push(hidden)

namespace mygramdb::client::internal {

/// Whether @p op compares against a value.
bool FilterOpTakesValue(FilterOp op);

/**
 * @brief Validate that a string does not contain ASCII control characters
 */
std::optional<std::string> ValidateNoControlCharacters(const std::string& value, const char* field_name);

/**
 * @brief Validate an identifier that will be emitted as a bare protocol token
 *
 * Used for unquoted identifiers (table names, primary keys, sort columns, filter keys)
 * that are sent on the wire without quoting. Whitespace splits tokens, while
 * quotes and backslashes alter the protocol tokenizer's quote/escape state.
 *
 * @param value Identifier value
 * @param field_name Human-readable field name for error messages
 * @return nullopt on success, or error message string on failure
 */
std::optional<std::string> ValidateIdentifier(const std::string& value, const char* field_name);

/**
 * @brief Validate common search inputs for control characters
 *
 * Checks table (identifier), query (free-form), and/not terms, and filter keys
 * (identifier) / filter values (free-form).
 *
 * @return nullopt on success, or error message string on failure
 */
std::optional<std::string> ValidateSearchInputs(const std::string& table, const std::string& query,
                                                const std::vector<std::string>& and_terms,
                                                const std::vector<std::string>& not_terms,
                                                const std::vector<std::pair<std::string, std::string>>& filters);

/// Whether @p text is empty or holds only the whitespace the server tokenizer splits on.
bool IsBlank(std::string_view text);

/**
 * @brief Validation shared by typed SEARCH and COUNT, all of it before anything is sent
 *
 * Literal and boolean modes need non-blank query text; match-all needs none. IS NULL and
 * IS NOT NULL filters carry no value.
 */
std::optional<std::string> ValidateTypedQuery(const std::string& table, const std::string& query, QueryMode mode,
                                              const std::vector<std::string>& and_terms,
                                              const std::vector<std::string>& not_terms,
                                              const std::vector<FilterCondition>& filters);

}  // namespace mygramdb::client::internal

#pragma GCC visibility pop
