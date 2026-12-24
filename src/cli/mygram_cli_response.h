/**
 * @file mygram_cli_response.h
 * @brief What a server reply means to the command-line client, and how it is printed
 */

#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "server/protocol_constants.h"
#include "utils/error.h"

namespace mygramdb::cli {

// Re-exported protocol constants (also referenced from tests)
constexpr size_t kErrorPrefixLength = mygramdb::server::protocol::kErrorPrefixLen;
constexpr size_t kOkSavedPrefixLength = mygramdb::server::protocol::kOkSavedPrefixLen;
constexpr size_t kOkLoadedPrefixLength = mygramdb::server::protocol::kOkLoadedPrefixLen;

constexpr int kExitSuccess = 0;
constexpr int kExitFailure = 1;

/**
 * @brief Replace all CRLF (\r\n) sequences with LF (\n).
 *
 * Many multi-line server responses (INFO, REPLICATION STATUS, CONFIG, etc.)
 * use CRLF line endings on the wire. Convert to plain LF for terminal output.
 */
std::string NormalizeCrlf(std::string str);

/**
 * @brief Strip a trailing "END" line marker (with optional surrounding LF) from
 *        a response body. Multi-line responses such as INFO, REPLICATION,
 *        CACHE_STATS, DUMP_INFO emit a trailing "END" sentinel.
 */
std::string StripTrailingEndMarker(std::string str);

/**
 * @brief Pretty-print a server response.
 */
void PrintResponse(const std::string& response);

[[nodiscard]] int ExitCodeForSingleCommandResponse(std::string_view response);

[[nodiscard]] bool IsConnectionFailureCode(mygram::utils::ErrorCode code);

/** @brief Whether the request may have reached the server although no reply arrived */
[[nodiscard]] bool MayHaveRun(std::string_view response, std::optional<mygram::utils::ErrorCode> error_code);

[[nodiscard]] bool IsWaitReadyRetryableResponse(std::string_view response);

[[nodiscard]] bool IsWaitReadyRetryableResponse(std::string_view response,
                                                std::optional<mygram::utils::ErrorCode> error_code);

/**
 * @brief Detect a not-ready OK INFO reply whose readiness reason line says it needs operator action.
 */
[[nodiscard]] bool InfoNeedsOperatorAction(std::string_view response);

}  // namespace mygramdb::cli
