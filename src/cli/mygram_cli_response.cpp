/**
 * @file mygram_cli_response.cpp
 * @brief What a server reply means to the command-line client, and how it is printed
 */

#include "cli/mygram_cli_response.h"

#include <cstdint>
#include <iostream>
#include <sstream>
#include <utility>
#include <vector>

#include "client/mygramclient.h"
#include "client/wire_quoting.h"
#include "server/protocol_constants.h"
#include "utils/string_utils.h"

namespace mygramdb::cli {

namespace lib = mygramdb::client;
namespace proto = mygramdb::server::protocol;

using mygram::utils::ToUpper;

std::string NormalizeCrlf(std::string str) {
  size_t pos = 0;
  while ((pos = str.find("\r\n", pos)) != std::string::npos) {
    str.replace(pos, 2, "\n");
    pos += 1;
  }
  return str;
}

std::string StripTrailingEndMarker(std::string str) {
  // Trim trailing newlines first
  while (!str.empty() && (str.back() == '\n' || str.back() == '\r')) {
    str.pop_back();
  }
  // Remove trailing "END"
  constexpr const char* kEnd = "END";
  constexpr size_t kEndLen = 3;
  if (str.size() >= kEndLen && str.compare(str.size() - kEndLen, kEndLen, kEnd) == 0) {
    // Check that "END" is at start-of-line (preceded by '\n' or buffer start)
    bool at_line_start = (str.size() == kEndLen) || str[str.size() - kEndLen - 1] == '\n';
    if (at_line_start) {
      str.erase(str.size() - kEndLen);
      // Trim trailing newlines that preceded END
      while (!str.empty() && (str.back() == '\n' || str.back() == '\r')) {
        str.pop_back();
      }
    }
  }
  return str;
}

namespace {

/**
 * @brief Helper: case-sensitive prefix check.
 */
bool StartsWith(std::string_view str, std::string_view prefix) {
  return str.size() >= prefix.size() && str.compare(0, prefix.size(), prefix) == 0;
}

/**
 * @brief Decode the primary key and the quoted `key="..."` values of a DOC body for display
 *
 * Uses ParseWireToken, the decoder the client library applies to the same
 * values (spec/tcp-commands.md §11.1). A malformed key or value is shown as received.
 */
std::string DecodeGetDocBodyForDisplay(std::string_view body) {
  std::string result;
  result.reserve(body.size());

  // "DOC <primary key>" precedes the values; a key may itself hold `="`.
  size_t start = 0;
  std::string verb;
  std::string primary_key;
  if (size_t pos = 0; lib::detail::ParseWireToken(body, pos, verb) && pos < body.size()) {
    if (!lib::detail::ParseWireToken(body, pos, primary_key)) {
      return std::string(body);
    }
    result += verb + ' ' + primary_key;
    start = pos;
  }

  for (size_t i = start; i < body.size(); ++i) {
    result += body[i];
    if (body[i] != '=' || i + 1 >= body.size() || body[i + 1] != '"') {
      continue;
    }

    size_t pos = i + 1;
    std::string value;
    if (!lib::detail::ParseWireToken(body, pos, value)) {
      result.append(body.substr(i + 1));
      break;
    }
    result += value;
    i = pos - 1;
  }

  return result;
}

/**
 * @brief Detect an OK INFO reply that reports readiness: not_ready.
 */
bool IsNotReadyInfo(std::string_view response) {
  static const std::string kNotReadyLine =
      std::string(proto::kInfoReadinessKey) + ": " + std::string(proto::kInfoReadinessNotReady);
  return StartsWith(response, proto::kOkInfoPrefix) && response.find(kNotReadyLine) != std::string_view::npos;
}

/**
 * @brief Print a response of the form
 *        "OK <verb> <maybe-args>\r\n<key>: <value>\r\n...END" by emitting
 *        the first line with "OK " stripped, then the (CRLF-normalized,
 *        END-stripped) body if there is one.
 */
void PrintHeaderAndBody(const std::string& response) {
  constexpr size_t kOkPrefixLen = 3;  // strlen("OK ")
  auto first_lf = response.find('\n');
  std::string first_line = (first_lf == std::string::npos) ? response : response.substr(0, first_lf);
  while (!first_line.empty() && first_line.back() == '\r') {
    first_line.pop_back();
  }
  std::cout << first_line.substr(kOkPrefixLen) << '\n';
  if (first_lf != std::string::npos) {
    std::string body = response.substr(first_lf + 1);
    body = StripTrailingEndMarker(NormalizeCrlf(std::move(body)));
    if (!body.empty()) {
      std::cout << body << '\n';
    }
  }
}

/**
 * @brief Format the body of a multi-line response by stripping the leading
 *        status line (up to the first newline), normalizing CRLF→LF, and
 *        removing the trailing "END" marker (if any).
 */
std::string FormatMultiLineBody(const std::string& response) {
  auto first_lf = response.find('\n');
  if (first_lf == std::string::npos) {
    return NormalizeCrlf(response);
  }
  std::string body = response.substr(first_lf + 1);
  body = NormalizeCrlf(std::move(body));
  // Strip leading blank lines (server emits "OK INFO\r\n\r\n")
  while (!body.empty() && body.front() == '\n') {
    body.erase(0, 1);
  }
  body = StripTrailingEndMarker(std::move(body));
  return body;
}

void PrintSearchOrCountResponse(const std::string& response, bool is_search) {
  // The response may contain a DEBUG block separated by "\r\n\r\n".
  size_t debug_separator = response.find("\r\n\r\n");
  std::string main_response = (debug_separator != std::string::npos) ? response.substr(0, debug_separator) : response;
  std::string debug_section = (debug_separator != std::string::npos) ? response.substr(debug_separator + 4) : "";

  std::istringstream iss(main_response);
  std::string status;
  std::string keyword;
  iss >> status >> keyword;

  if (is_search) {
    uint64_t count = 0;
    iss >> count;

    std::vector<std::string> ids;
    std::vector<std::string> snippets;

    if (main_response.find('\n') == std::string::npos) {
      // Primary keys on the header line are quoted/escaped per spec
      // §11.1 whenever they contain whitespace or special characters
      // (ResponseFormatter, response_formatter.cpp); plain iss >> token
      // whitespace-splitting would cut a quoted key like "a b" into two
      // ids. ParseWireToken is the matching decoder for QuoteWireToken.
      if (!iss.eof()) {
        size_t token_pos = static_cast<size_t>(iss.tellg());
        std::string token;
        while (lib::detail::ParseWireToken(main_response, token_pos, token)) {
          ids.push_back(token);
        }
      }
    } else {
      size_t first_line_end = main_response.find('\n');
      std::istringstream rows(main_response.substr(first_line_end + 1));
      std::string line;
      while (std::getline(rows, line)) {
        if (!line.empty() && line.back() == '\r') {
          line.pop_back();
        }
        if (line.empty()) {
          continue;
        }

        size_t tab_pos = line.find('\t');
        const std::string pk_field = (tab_pos == std::string::npos) ? line : line.substr(0, tab_pos);
        size_t pk_pos = 0;
        std::string decoded_pk;
        ids.push_back(lib::detail::ParseWireToken(pk_field, pk_pos, decoded_pk) ? decoded_pk : pk_field);
        if (tab_pos == std::string::npos) {
          snippets.emplace_back();
        } else {
          snippets.push_back(line.substr(tab_pos + 1));
        }
      }
    }

    std::cout << '(' << count << " results";
    if (!ids.empty()) {
      std::cout << ", showing " << ids.size() << ')';
    } else {
      std::cout << ')';
    }
    std::cout << '\n';

    for (size_t i = 0; i < ids.size(); ++i) {
      std::cout << (i + 1) << ") " << ids[i] << '\n';
      if (i < snippets.size() && !snippets[i].empty()) {
        std::cout << "   " << NormalizeCrlf(snippets[i]) << '\n';
      }
    }
  } else {
    uint64_t count = 0;
    iss >> count;
    std::cout << "(integer) " << count << '\n';
  }

  if (!debug_section.empty()) {
    std::cout << '\n' << NormalizeCrlf(debug_section);
    if (debug_section.back() != '\n' && debug_section.back() != '\r') {
      std::cout << '\n';
    }
  }
}

}  // namespace

void PrintResponse(const std::string& response) {
  if (response.empty()) {
    std::cout << '\n';
    return;
  }

  // Order matters: check more specific prefixes before more general ones.
  if (StartsWith(response, proto::kOkResultsPrefix)) {
    PrintSearchOrCountResponse(response, /*is_search=*/true);
    return;
  }
  if (StartsWith(response, proto::kOkCountPrefix)) {
    PrintSearchOrCountResponse(response, /*is_search=*/false);
    return;
  }
  if (StartsWith(response, proto::kOkDebugOn)) {
    std::cout << "Debug mode enabled\n";
    return;
  }
  if (StartsWith(response, proto::kOkDebugOff)) {
    std::cout << "Debug mode disabled\n";
    return;
  }
  if (StartsWith(response, proto::kOkOptimizedPrefix)) {
    std::cout << response.substr(proto::kOkPrefixLen) << '\n';
    return;
  }
  if (StartsWith(response, proto::kOkDocPrefix)) {
    std::cout << DecodeGetDocBodyForDisplay(response.substr(proto::kOkPrefixLen)) << '\n';
    return;
  }
  if (StartsWith(response, proto::kOkSavedPrefix)) {
    std::cout << "Snapshot saved to: " << response.substr(kOkSavedPrefixLength) << '\n';
    return;
  }
  if (StartsWith(response, proto::kOkLoadedPrefix)) {
    std::cout << "Snapshot loaded from: " << response.substr(kOkLoadedPrefixLength) << '\n';
    return;
  }
  if (StartsWith(response, proto::kOkReplicationStopped)) {
    std::cout << "Replication stopped successfully\n";
    return;
  }
  if (StartsWith(response, proto::kOkReplicationStarted)) {
    std::cout << "Replication started successfully\n";
    return;
  }
  if (StartsWith(response, proto::kOkInfoPrefix) || StartsWith(response, proto::kOkReplicationPrefix) ||
      StartsWith(response, proto::kOkCacheStatsPrefix) || StartsWith(response, proto::kOkDumpStatusPrefix) ||
      StartsWith(response, proto::kOkSyncStatusPrefix)) {
    // Multi-line responses with potential trailing END marker.
    // Strip leading status line + normalize CRLF + strip END.
    // Note: CONFIG SHOW emits "+OK\r\n..." (handled below), not "OK CONFIG".
    std::cout << FormatMultiLineBody(response) << '\n';
    return;
  }
  if (StartsWith(response, proto::kOkDumpInfoPrefix) || StartsWith(response, proto::kOkDumpStartedPrefix) ||
      StartsWith(response, proto::kOkDumpVerifiedPrefix)) {
    PrintHeaderAndBody(response);
    return;
  }
  if (StartsWith(response, proto::kOkFacetPrefix)) {
    // OK FACET <num>\r\n<value>\t<count>\r\n...
    PrintHeaderAndBody(response);
    return;
  }
  if (StartsWith(response, proto::kOkCacheCleared) || StartsWith(response, proto::kOkCacheEnabled) ||
      StartsWith(response, proto::kOkCacheDisabled) || StartsWith(response, proto::kOkSyncPrefix)) {
    // Single-line status responses; strip "OK "
    std::cout << response.substr(proto::kOkPrefixLen) << '\n';
    return;
  }
  if (StartsWith(response, proto::kPlusOkPrefix)) {
    // Admin / variable responses: "+OK\r\n<body>" or "+OK <message>"
    std::string body = response.substr(proto::kPlusOkPrefixLen);
    if (!body.empty() && (body.front() == '\r' || body.front() == '\n')) {
      body = NormalizeCrlf(std::move(body));
      // Trim leading newlines after normalization
      while (!body.empty() && body.front() == '\n') {
        body.erase(0, 1);
      }
    } else if (!body.empty() && body.front() == ' ') {
      body.erase(0, 1);
    }
    // Trim trailing whitespace/newlines
    while (!body.empty() && (body.back() == '\n' || body.back() == '\r' || body.back() == ' ')) {
      body.pop_back();
    }
    if (body.empty()) {
      std::cout << "OK\n";
    } else {
      std::cout << body << '\n';
    }
    return;
  }
  if (StartsWith(response, proto::kErrorPrefix)) {
    std::cerr << "(error) " << response.substr(kErrorPrefixLength) << '\n';
    return;
  }
  if (StartsWith(response, "(error) ")) {
    std::cerr << NormalizeCrlf(response) << '\n';
    return;
  }

  // Fallback: print as-is, but normalize CRLF so multi-line responses we
  // forgot to handle still display readably.
  std::cout << NormalizeCrlf(response) << '\n';
}

int ExitCodeForSingleCommandResponse(std::string_view response) {
  const bool server_error = response.size() >= proto::kErrorPrefix.size() &&
                            response.compare(0, proto::kErrorPrefix.size(), proto::kErrorPrefix) == 0;
  const bool client_error = response.rfind("(error) ", 0) == 0;
  const bool error_response = server_error || client_error;
  const bool disconnected = error_response && (response.find("SERVER_DISCONNECTED") != std::string_view::npos ||
                                               response.find("SERVER_TIMEOUT") != std::string_view::npos);
  const bool failure = server_error || client_error || disconnected;
  return failure ? kExitFailure : kExitSuccess;
}

bool IsConnectionFailureCode(mygram::utils::ErrorCode code) {
  using mygram::utils::ErrorCode;
  switch (code) {
    case ErrorCode::kClientNotConnected:
    case ErrorCode::kClientConnectionFailed:
    case ErrorCode::kClientSendFailed:
    case ErrorCode::kClientReceiveFailed:
    case ErrorCode::kClientTimeout:
    case ErrorCode::kClientConnectionClosed:
      return true;
    default:
      return false;
  }
}

bool MayHaveRun(std::string_view response, std::optional<mygram::utils::ErrorCode> error_code) {
  using mygram::utils::ErrorCode;
  return error_code.has_value() && !StartsWith(response, proto::kErrorPrefix) && IsConnectionFailureCode(*error_code) &&
         *error_code != ErrorCode::kClientNotConnected && *error_code != ErrorCode::kClientConnectionFailed;
}

bool IsWaitReadyRetryableResponse(std::string_view response) {
  std::optional<mygram::utils::ErrorCode> code;
  if (auto server_error = lib::ParseServerErrorResponse(response); server_error.has_value()) {
    code = server_error->code();
  }
  return IsWaitReadyRetryableResponse(response, code);
}

bool IsWaitReadyRetryableResponse(std::string_view response, std::optional<mygram::utils::ErrorCode> error_code) {
  using mygram::utils::ErrorCode;
  // INFO's own readiness field (info_formatter.cpp) is the one
  // non-ready signal that never arrives as an ERROR frame -- an OK INFO
  // response has no error_code at all -- so it is checked directly on
  // the response body, ahead of every ERROR-frame-only branch below.
  if (IsNotReadyInfo(response)) {
    return !InfoNeedsOperatorAction(response);
  }

  if (error_code.has_value() && *error_code != ErrorCode::kClientServerError) {
    if (StartsWith(response, proto::kErrorPrefix)) {
      return *error_code == ErrorCode::kServerLoading || *error_code == ErrorCode::kServerNotReady;
    }
    return IsConnectionFailureCode(*error_code);
  }

  // Compatibility path for untyped ERROR replies from pre-code servers and
  // legacy locally formatted client errors.
  std::string upper_response = ToUpper(std::string(response));
  if (upper_response.rfind("(ERROR) SERVER_DISCONNECTED", 0) == 0 ||
      upper_response.rfind("(ERROR) SERVER_TIMEOUT", 0) == 0) {
    return true;
  }
  const bool error_response =
      StartsWith(upper_response, proto::kErrorPrefix) || upper_response.rfind("(ERROR)", 0) == 0;
  if (!error_response) {
    return false;
  }
  return upper_response.find("SERVER IS LOADING") != std::string::npos ||
         upper_response.find("NOT_READY") != std::string::npos ||
         upper_response.find("NOT READY") != std::string::npos ||
         upper_response.find("REPLICATION IS NOT RUNNING") != std::string::npos ||
         upper_response.find("REPLICATION NOT RUNNING") != std::string::npos;
}

bool InfoNeedsOperatorAction(std::string_view response) {
  constexpr std::string_view kCrlf = "\r\n";
  static const std::string kReason =
      std::string(proto::kInfoReadinessReasonKey) + ": " + std::string(proto::kReadinessReasonNeedsOperator);
  if (!IsNotReadyInfo(response)) {
    return false;
  }
  const size_t header_end = response.find(kCrlf);
  if (header_end == std::string_view::npos || response.substr(0, header_end) != proto::kOkInfoPrefix) {
    return false;
  }
  response.remove_prefix(header_end + kCrlf.size());
  for (size_t line_end = response.find(kCrlf); line_end != std::string_view::npos; line_end = response.find(kCrlf)) {
    const auto line = response.substr(0, line_end);
    if (line == kReason) {
      return true;
    }
    if (line == "END") {
      break;
    }
    response.remove_prefix(line_end + kCrlf.size());
  }
  return false;
}

}  // namespace mygramdb::cli
