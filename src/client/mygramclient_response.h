/**
 * @file mygramclient_response.h
 * @brief Reading the parts of a server reply; not installed
 */

#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/mygramclient.h"
#include "utils/error.h"
#include "utils/expected.h"

// Hidden: the shared library must not export these.
#pragma GCC visibility push(hidden)

namespace mygramdb::client::internal {

std::string TrimAsciiWhitespace(std::string_view value);

/**
 * @brief Check if response is an error and return appropriate Expected
 */
mygram::utils::Expected<void, mygram::utils::Error> CheckErrorResponse(const std::string& response);

/**
 * @brief Parse "key: value" formatted lines (Redis-style) into pairs
 *
 * Splits the input on "\r\n" (or "\n"), skips empty lines and comment lines
 * starting with '#', and returns each remaining line as a (key, value) pair.
 * Both key and value are whitespace-trimmed. Lines without ':' are ignored.
 *
 * @param str Raw response body (may contain a leading status line)
 * @return Vector of trimmed key/value pairs in source order
 */
std::vector<std::pair<std::string, std::string>> ParseColonKeyValueLines(const std::string& str);

mygram::utils::Expected<CacheStatistics, mygram::utils::Error> ParseCacheStatisticsResponse(
    const std::string& response);

/**
 * @brief Parse the server's "# DEBUG" block (line-based, key: value)
 *
 * The block is delimited from the main response by a blank line ("\r\n\r\n")
 * and starts with a "# DEBUG" header. Subsequent lines have the form
 * "key: value\r\n", with time fields suffixed by "ms". Unknown keys are
 * ignored for forward compatibility.
 *
 * @param debug_block The raw debug section text (may include the "# DEBUG"
 *                    header line and trailing CRLFs)
 * @return Populated DebugInfo, or std::nullopt if no recognised fields parsed
 */
std::optional<DebugInfo> ParseDebugInfo(const std::string& debug_block);

/**
 * @brief Split the raw response into (main, debug) sections
 *
 * The server appends an optional "# DEBUG" block to SEARCH/COUNT responses,
 * separated by a blank line ("\r\n\r\n"). Returns the main portion and an
 * optional debug portion (without the leading separator). If no separator
 * exists, debug is empty and main equals the input.
 */
std::pair<std::string, std::string> SplitDebugBlock(const std::string& response);

/**
 * @brief Parse key=value pairs from a whitespace-tokenised string
 *
 * Used for response fragments where the server emits "key=value" tokens
 * separated by whitespace (e.g. GET document filter fields). Values are
 * decoded per spec/tcp-commands.md §11.1 by ParseWireToken, the same decoder
 * SEARCH primary keys use.
 *
 * @return The pairs, or std::nullopt when a quoted value is malformed
 */
std::optional<std::vector<std::pair<std::string, std::string>>> ParseKeyValuePairs(std::string_view str);

}  // namespace mygramdb::client::internal

#pragma GCC visibility pop
