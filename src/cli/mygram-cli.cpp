/**
 * @file mygram-cli.cpp
 * @brief Command-line client for MygramDB (redis-cli style)
 *
 * This file is a thin CLI wrapper around mygramdb::client::MygramClient.
 * The library handles socket I/O, hostname resolution, response framing,
 * and timeouts; the CLI adds:
 *   - Argument parsing for connection, timeout, retry, and display options
 *   - Connect-with-retry semantics and helpful error hints
 *   - Pretty-printing of protocol responses
 *   - Optional readline-based tab completion
 */

#include <unistd.h>

#include <algorithm>
#include <array>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "cli/mygram_cli_response.h"
#include "client/mygramclient.h"
#include "client/protocol_detection.h"
#include "client/wire_quoting.h"
#include "config/config.h"
#include "server/protocol_constants.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/numeric_parse.h"
#include "utils/string_utils.h"
#include "version.h"

#ifdef HAVE_READLINE
#include <readline/history.h>
#include <readline/readline.h>
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define USE_READLINE 1
#endif

namespace {

namespace lib = mygramdb::client;
namespace proto = mygramdb::server::protocol;

using namespace mygramdb::cli;

// CLI behavior constants
constexpr int kMaxWaitReadyRetries = 100;  // ~5 minutes at 3s interval
constexpr uint16_t kDefaultPort = static_cast<uint16_t>(mygramdb::config::defaults::kTcpPort);
constexpr uint32_t kInteractiveTimeoutMs = 30000;     // 30 seconds for interactive sessions
constexpr uint32_t kLongOperationTimeoutMs = 300000;  // 5 minutes for synchronous maintenance operations
constexpr int kMinTcpPort = 1;
constexpr int kMaxTcpPort = 65535;
constexpr unsigned char kAsciiPrintableMin = 0x20;  // First printable ASCII codepoint

// =============================================================================
// String helpers
// =============================================================================

using mygram::utils::ToUpper;
using mygram::utils::TrimAsciiWhitespace;

/**
 * @brief Make typed text sendable as one request line
 *
 * A tab separates words like a space; other control bytes, which the client
 * rejects because they would break the frame, are dropped.
 */
std::string CleanCommandText(std::string_view text) {
  constexpr unsigned char kAsciiDelete = 0x7F;
  std::string result;
  result.reserve(text.size());
  for (char character : text) {
    const auto byte = static_cast<unsigned char>(character);
    if (character == '\t') {
      result += ' ';
    } else if (byte >= kAsciiPrintableMin && byte != kAsciiDelete) {
      result += character;
    }
  }
  return result;
}

std::string JoinArgsForCommand(const std::vector<std::string>& args) {
  std::string result;
  for (size_t i = 0; i < args.size(); ++i) {
    if (i > 0) {
      result += ' ';
    }
    // argv already preserves the caller's argument boundaries. Re-quoting an
    // argument containing spaces changes boolean groups such as
    // "(golang OR python)" into a literal phrase.
    result += CleanCommandText(args[i]);
  }
  return result;
}

std::optional<std::string> ParseDumpSaveFilepath(std::string_view command) {
  // Match the keywords the way the server dispatches them (case-insensitive, any whitespace between).
  const auto tokens = lib::detail::TokenizeRequest(command);
  if (tokens.size() < 2 || tokens[1].quoted || !lib::detail::EqualsIgnoreAsciiCase(tokens[0].text, "DUMP") ||
      !lib::detail::EqualsIgnoreAsciiCase(tokens[1].text, "SAVE")) {
    return std::nullopt;
  }
  // Same rule as the server parser: the last non-empty token is the path, and a
  // flag leaves the line to the server so it answers with its own error.
  std::string filepath;
  for (size_t i = 2; i < tokens.size(); ++i) {
    // A closed quote ends before its closing character, so text reaching the end of the line has none.
    const auto& text = tokens[i].text;
    if (tokens[i].quoted && text.data() + text.size() == command.data() + command.size()) {
      return std::nullopt;
    }
    std::string token = lib::detail::DecodeRequestToken(tokens[i]);
    if (token.empty()) {
      continue;
    }
    if (token.front() == '-') {
      return std::nullopt;
    }
    filepath = std::move(token);
  }
  return filepath;
}

/**
 * @brief Commands that can be sent again when it is unknown whether the first copy ran
 *
 * The one list every retry path consults. Anything absent may have changed
 * server state before the reply was lost. An empty subcommand covers all forms.
 */
struct ResendableCommand {
  std::string_view verb;
  std::string_view subcommand;
};
constexpr std::array<ResendableCommand, 15> kResendableCommands = {{{"SEARCH", ""},
                                                                    {"COUNT", ""},
                                                                    {"GET", ""},
                                                                    {"FACET", ""},
                                                                    {"INFO", ""},
                                                                    {"SHOW", ""},
                                                                    {"CONFIG", ""},
                                                                    {"AUTH", ""},
                                                                    {"DEBUG", ""},
                                                                    {"DUMP", "STATUS"},
                                                                    {"DUMP", "INFO"},
                                                                    {"DUMP", "VERIFY"},
                                                                    {"SYNC", "STATUS"},
                                                                    {"CACHE", "STATS"},
                                                                    {"REPLICATION", "STATUS"}}};

bool IsSafeToResend(std::string_view command) {
  const auto tokens = lib::detail::TokenizeRequest(command);
  if (tokens.empty()) {
    return false;
  }
  return std::any_of(kResendableCommands.begin(), kResendableCommands.end(), [&tokens](const ResendableCommand& entry) {
    return lib::detail::EqualsIgnoreAsciiCase(tokens[0].text, entry.verb) &&
           (entry.subcommand.empty() ||
            (tokens.size() > 1 && lib::detail::EqualsIgnoreAsciiCase(tokens[1].text, entry.subcommand)));
  });
}

// =============================================================================
// Tab completion (readline)
// =============================================================================

#ifdef USE_READLINE

// NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays,cppcoreguidelines-avoid-non-const-global-variables)
const char* command_list[] = {"SEARCH", "COUNT",       "GET",   "INFO",  "CONFIG", "FACET", "SET",
                              "SHOW",   "REPLICATION", "DEBUG", "CACHE", "DUMP",   "SYNC",  "OPTIMIZE",
                              "AUTH",   "quit",        "exit",  "help",  nullptr};

char* CommandGenerator(const char* text, int state) {
  static int list_index;
  static int len;
  const char* name = nullptr;

  if (state == 0) {
    list_index = 0;
    len = static_cast<int>(strlen(text));
  }

  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-constant-array-index)
  while ((name = command_list[list_index++]) != nullptr) {
    if (strncasecmp(name, text, len) == 0) {
      // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
      return strdup(name);
    }
  }
  return nullptr;
}

std::vector<std::string> ParseTokens(const std::string& line) {
  std::vector<std::string> tokens;
  std::istringstream iss(line);
  std::string token;
  while (iss >> token) {
    tokens.push_back(token);
  }
  return tokens;
}

char* KeywordGenerator(const std::vector<std::string>& keywords, const char* text, int state) {
  static size_t list_index;
  static int len;

  if (state == 0) {
    list_index = 0;
    len = static_cast<int>(strlen(text));
  }

  while (list_index < keywords.size()) {
    const std::string& name = keywords[list_index++];
    if (len == 0 || strncasecmp(name.c_str(), text, len) == 0) {
      // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
      return strdup(name.c_str());
    }
  }
  return nullptr;
}

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::vector<std::string> current_keywords;

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::vector<std::string> available_tables;

char* KeywordGeneratorWrapper(const char* text, int state) {
  return KeywordGenerator(current_keywords, text, state);
}

bool TokenListContains(const std::vector<std::string>& tokens, const std::string& upper_keyword) {
  return std::any_of(tokens.begin(), tokens.end(),
                     [&upper_keyword](const std::string& token) { return ToUpper(token) == upper_keyword; });
}

std::string PreviousTokenUpper(const std::vector<std::string>& tokens) {
  if (!tokens.empty()) {
    return ToUpper(tokens.back());
  }
  return "";
}

char** CommandCompletion(const char* text, int start, int /* end */) {
  rl_attempted_completion_over = 1;

  std::string line(rl_line_buffer, start);
  std::vector<std::string> tokens = ParseTokens(line);

  // Beginning of the line: complete command names
  if (tokens.empty()) {
    return rl_completion_matches(text, CommandGenerator);
  }

  std::string command = ToUpper(tokens[0]);
  size_t token_count = tokens.size();

  // Helper: when no useful suggestions exist, return nullptr so readline
  // falls back to "no completion" (rather than auto-inserting a placeholder).

  if (command == "SEARCH") {
    std::string prev = PreviousTokenUpper(tokens);
    if (prev == "SORT") {
      current_keywords = {"BY", "ASC", "DESC"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    if (prev == "BY" && TokenListContains(tokens, "SORT")) {
      current_keywords = {"ASC", "DESC"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    if (token_count == 1) {
      if (!available_tables.empty()) {
        current_keywords = available_tables;
        return rl_completion_matches(text, KeywordGeneratorWrapper);
      }
      return nullptr;
    }
    if (token_count == 2) {
      // No useful suggestion for free-form search text
      return nullptr;
    }
    current_keywords = {"AND", "OR", "NOT", "FILTER", "SORT", "LIMIT", "OFFSET", "HIGHLIGHT", "FUZZY"};
    return rl_completion_matches(text, KeywordGeneratorWrapper);
  }

  if (command == "COUNT") {
    if (token_count == 1) {
      if (!available_tables.empty()) {
        current_keywords = available_tables;
        return rl_completion_matches(text, KeywordGeneratorWrapper);
      }
      return nullptr;
    }
    if (token_count == 2) {
      return nullptr;
    }
    current_keywords = {"AND", "OR", "NOT", "FILTER"};
    return rl_completion_matches(text, KeywordGeneratorWrapper);
  }

  if (command == "FACET" && token_count > 2) {
    current_keywords = {"AND", "OR", "NOT", "FILTER", "LIMIT"};
    return rl_completion_matches(text, KeywordGeneratorWrapper);
  }

  if (command == "GET" || command == "FACET" || command == "OPTIMIZE") {
    if (token_count == 1) {
      if (!available_tables.empty()) {
        current_keywords = available_tables;
        return rl_completion_matches(text, KeywordGeneratorWrapper);
      }
    }
    return nullptr;
  }

  if (command == "CONFIG") {
    if (token_count == 1) {
      current_keywords = {"HELP", "SHOW", "VERIFY"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    if (token_count == 2 && PreviousTokenUpper(tokens) == "VERIFY") {
      rl_attempted_completion_over = 0;
    }
    return nullptr;
  }

  if (command == "SHOW") {
    if (token_count == 1) {
      current_keywords = {"VARIABLES"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    if (token_count == 2 && PreviousTokenUpper(tokens) == "VARIABLES") {
      current_keywords = {"LIKE"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    return nullptr;
  }

  if (command == "REPLICATION") {
    if (token_count == 1) {
      current_keywords = {"STATUS", "STOP", "START"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    return nullptr;
  }

  if (command == "DEBUG") {
    if (token_count == 1) {
      // DEBUG accepts ON/OFF subcommands. OPTIMIZE is a separate top-level
      // command (handled by query_parser) and was incorrectly listed here.
      current_keywords = {"ON", "OFF"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    return nullptr;
  }

  if (command == "CACHE") {
    if (token_count == 1) {
      current_keywords = {"STATS", "CLEAR", "ENABLE", "DISABLE"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    if (token_count == 2 && PreviousTokenUpper(tokens) == "CLEAR" && !available_tables.empty()) {
      current_keywords = available_tables;
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    return nullptr;
  }

  if (command == "DUMP") {
    if (token_count == 1) {
      current_keywords = {"SAVE", "LOAD", "VERIFY", "INFO", "STATUS"};
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    const std::string subcommand = PreviousTokenUpper(tokens);
    if (token_count == 2 &&
        (subcommand == "SAVE" || subcommand == "LOAD" || subcommand == "VERIFY" || subcommand == "INFO")) {
      // Defer to filename completion
      rl_attempted_completion_over = 0;
      return nullptr;
    }
    return nullptr;
  }

  if (command == "SYNC") {
    if (token_count == 1) {
      current_keywords = {"STOP", "STATUS"};
      if (!available_tables.empty()) {
        current_keywords.insert(current_keywords.end(), available_tables.begin(), available_tables.end());
      }
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    if (token_count == 2 && PreviousTokenUpper(tokens) == "STOP" && !available_tables.empty()) {
      current_keywords = available_tables;
      return rl_completion_matches(text, KeywordGeneratorWrapper);
    }
    return nullptr;
  }

  return nullptr;
}
#endif

// =============================================================================
// Configuration
// =============================================================================

struct Config {
  std::string host = "127.0.0.1";
  uint16_t port = kDefaultPort;
  bool interactive = true;
  bool wait_ready = false;
  int retry_count = 0;     // Number of retries (0 = no retry)
  int retry_interval = 3;  // Seconds between retries
  bool retry_count_explicit = false;
  uint32_t timeout_ms = kInteractiveTimeoutMs;
  uint32_t connect_timeout_ms = kInteractiveTimeoutMs;
  uint32_t dump_save_timeout_ms = kLongOperationTimeoutMs;
  uint32_t dump_load_timeout_ms = kLongOperationTimeoutMs;
  uint32_t dump_verify_timeout_ms = kLongOperationTimeoutMs;
  uint32_t optimize_timeout_ms = kLongOperationTimeoutMs;
  std::string socket_path;
};

// =============================================================================
// Port parsing
// =============================================================================

struct ParsedPort {
  uint16_t port = 0;
  bool ok = false;
  std::string error;
};

ParsedPort ParsePort(const std::string& str) {
  ParsedPort result;
  auto parsed = mygram::utils::ParseNumeric<int32_t>(str);
  if (!parsed.has_value()) {
    result.error = "Invalid port number: '" + str + "'";
    return result;
  }
  if (*parsed < kMinTcpPort || *parsed > kMaxTcpPort) {
    result.error = "Port out of range [1, 65535]: " + str;
    return result;
  }
  result.port = static_cast<uint16_t>(*parsed);
  result.ok = true;
  return result;
}

// =============================================================================
// CLI client wrapper
// =============================================================================

class MygramClient {
 public:
  // NOLINTNEXTLINE(google-explicit-constructor) -- intentional single-arg ctor
  explicit MygramClient(Config config) : config_(std::move(config)) {
    lib::ClientConfig lib_cfg;
    lib_cfg.host = config_.host;
    lib_cfg.port = config_.port;
    lib_cfg.unix_socket_path = config_.socket_path;
    lib_cfg.timeout_ms = config_.timeout_ms;
    lib_cfg.connect_timeout_ms = config_.connect_timeout_ms;
    lib_cfg.dump_save_timeout_ms = config_.dump_save_timeout_ms;
    lib_cfg.dump_load_timeout_ms = config_.dump_load_timeout_ms;
    lib_cfg.dump_verify_timeout_ms = config_.dump_verify_timeout_ms;
    lib_cfg.optimize_timeout_ms = config_.optimize_timeout_ms;
    lib_cfg.recv_buffer_size = proto::kDefaultClientRecvBufferSize;
    client_ = std::make_unique<lib::MygramClient>(std::move(lib_cfg));
  }

  ~MygramClient() = default;

  MygramClient(const MygramClient&) = delete;
  MygramClient& operator=(const MygramClient&) = delete;
  MygramClient(MygramClient&&) = default;
  MygramClient& operator=(MygramClient&&) = default;

  bool Connect() {
    const int64_t max_attempts = int64_t{1} + config_.retry_count;

    for (int64_t attempt = 0; attempt < max_attempts; ++attempt) {
      if (attempt > 0) {
        std::cerr << "\nRetrying in " << config_.retry_interval << " seconds... (attempt " << (attempt + 1) << "/"
                  << max_attempts << ")\n";
        sleep(static_cast<unsigned int>(config_.retry_interval));
      }

      auto result = client_->Connect();
      if (result) {
        if (attempt > 0) {
          std::cerr << "\nConnected successfully after " << attempt << " retry(ies)!\n\n";
        }
        return true;
      }

      // Connection failed: print error and decide whether to retry.
      // The library already prefixes its own messages with "Connection
      // failed: " or "Failed to resolve host: ", so just emit the message
      // verbatim instead of double-prefixing.
      const std::string& message = result.error().message();
      bool refused = message.find("Connection refused") != std::string::npos ||
                     message.find("No such file or directory") != std::string::npos;

      std::cerr << message << '\n';
      PrintConnectionHints(message, config_.port);

      const bool unusable = result.error().code() == mygram::utils::ErrorCode::kClientInvalidArgument;
      if (unusable || (!refused && !config_.wait_ready)) {
        return false;  // Not retriable
      }
      // Otherwise loop and retry
    }

    return false;
  }

  void Disconnect() {
    if (client_) {
      client_->Disconnect();
    }
  }

  [[nodiscard]] bool IsConnected() const { return client_ && client_->IsConnected(); }

#ifdef USE_READLINE
  /**
   * @brief Fetch table names from server INFO response into available_tables.
   */
  void FetchTableNames() const {
    if (!IsConnected()) {
      return;
    }
    auto info = client_->Info();
    if (!info) {
      return;
    }
    available_tables = info->tables;
  }
#endif

  /**
   * @brief Send a raw command and return the response (or formatted error).
   *
   * Errors are returned with the legacy "(error) ..." string prefix so that
   * PrintResponse() can format them like other responses. Connection-loss
   * errors include the SERVER_DISCONNECTED / SERVER_TIMEOUT keyword.
   */
  [[nodiscard]] std::string SendCommand(const std::string& command,
                                        std::optional<mygram::utils::ErrorCode>* returned_error_code = nullptr) const {
    if (returned_error_code != nullptr) {
      returned_error_code->reset();
    }
    if (!IsConnected()) {
      if (returned_error_code != nullptr) {
        *returned_error_code = mygram::utils::ErrorCode::kClientNotConnected;
      }
      return "(error) Not connected";
    }

    auto result = [this, &command]() -> mygram::utils::Expected<std::string, mygram::utils::Error> {
      if (auto filepath = ParseDumpSaveFilepath(command); filepath.has_value()) {
        auto save_result = client_->Save(*filepath);
        if (!save_result) {
          return mygram::utils::MakeUnexpected(save_result.error());
        }
        return std::string(proto::kOkSavedPrefix) + *save_result;
      }
      return client_->SendCommand(command);
    }();
    if (result) {
      if (returned_error_code != nullptr) {
        if (auto server_error = lib::ParseServerErrorResponse(*result); server_error.has_value()) {
          *returned_error_code = server_error->code();
        }
      }
      return *result;
    }

    using mygram::utils::ErrorCode;
    const auto& err = result.error();
    if (returned_error_code != nullptr) {
      *returned_error_code = err.code();
    }
    switch (err.code()) {
      case ErrorCode::kClientNotConnected:
        return "(error) Not connected";
      case ErrorCode::kClientConnectionClosed:
        return "(error) SERVER_DISCONNECTED: Server closed the connection. This usually means:\n"
               "  1. Server was shut down gracefully\n"
               "  2. Server crashed or encountered a fatal error\n"
               "  3. Server restarted and dropped all connections\n"
               "  4. Server refused this client (network.allow_cidrs, connection limit) or closed it as idle\n"
               "\nTry reconnecting to check if the server is still running.";
      case ErrorCode::kClientConnectionFailed:
      case ErrorCode::kClientSendFailed:
      case ErrorCode::kClientReceiveFailed:
        return "(error) SERVER_DISCONNECTED: " + err.message();
      case ErrorCode::kClientTimeout:
        return "(error) SERVER_TIMEOUT: " + err.message();
      default:
        // Every client error code is >= kClientNotConnected (7000); a
        // smaller value means CheckErrorResponse preserved a genuine
        // "ERROR <code> ..." frame from the server (e.g. DUMP SAVE's own
        // typed dispatch through client_->Save(), rather than the raw
        // passthrough client_->SendCommand() every other command uses).
        // Rebuilding the wire form here, instead of dropping the code,
        // keeps PrintResponse/IsWaitReadyRetryableResponse/
        // ExitCodeForSingleCommandResponse working the same way for a
        // server error regardless of which dispatch path produced it.
        if (err.code() < ErrorCode::kClientNotConnected) {
          return std::string(proto::kErrorPrefix) + std::to_string(static_cast<int>(err.code())) + " " + err.message();
        }
        return "(error) " + err.message();
    }
  }

  /** @return Process exit status: failure when the connection was lost. */
  [[nodiscard]] int RunInteractive() const {
    if (!config_.socket_path.empty()) {
      std::cerr << "mygram-cli " << config_.socket_path << '\n';
    } else {
      std::cerr << "mygram-cli " << config_.host << ":" << config_.port << '\n';
    }
    std::cerr << "Type 'quit' or 'exit' to exit, 'help' for help\n";
#ifdef USE_READLINE
    std::cerr << "Use TAB for context-aware command completion\n";
#endif
    std::cerr << '\n';

#ifdef USE_READLINE
    FetchTableNames();
    rl_attempted_completion_function = CommandCompletion;
    rl_outstream = stderr;
#endif

    const std::string prompt = config_.socket_path.empty() ? config_.host + ":" + std::to_string(config_.port) + "> "
                                                           : config_.socket_path + "> ";
    while (true) {
      std::string line;

#ifdef USE_READLINE
      // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
      char* raw_input = readline(prompt.c_str());
      if (raw_input == nullptr) {
        // EOF (Ctrl-D)
        std::cerr << '\n';
        break;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
      std::unique_ptr<char, decltype(&free)> input(raw_input, &free);
      line = TrimAsciiWhitespace(input.get());

      // Add only non-empty, non-trivial commands to history
      if (!line.empty() && !IsTrivialCommand(line)) {
        add_history(line.c_str());
      }
#else
      std::cerr << prompt;
      std::cerr.flush();
      if (!std::getline(std::cin, line)) {
        break;
      }
      line = TrimAsciiWhitespace(line);
#endif

      if (line.empty()) {
        continue;
      }

      if (line == "quit" || line == "exit") {
        std::cerr << "Bye!" << '\n';
        break;
      }

      if (line == "help") {
        PrintHelp();
        continue;
      }

      PrintResponse(SendCommand(CleanCommandText(line)));
      if (!IsConnected()) {
        std::cerr << "\nConnection to server lost. Exiting...\n";
        return kExitFailure;
      }
    }
    return kExitSuccess;
  }

  [[nodiscard]] int RunSingleCommand(const std::string& command) {
    std::string response;
    std::optional<mygram::utils::ErrorCode> error_code;
    const int64_t max_attempts = config_.wait_ready ? int64_t{1} + config_.retry_count : 1;
    for (int64_t attempt = 0; attempt < max_attempts; ++attempt) {
      if (attempt > 0) {
        std::cerr << "Server is not ready; retrying in " << config_.retry_interval << " seconds... (attempt "
                  << (attempt + 1) << "/" << max_attempts << ")\n";
        sleep(static_cast<unsigned int>(config_.retry_interval));
        if (!IsConnected()) {
          auto reconnect = client_->Connect();
          if (!reconnect) {
            response = "(error) SERVER_DISCONNECTED: " + reconnect.error().message();
            error_code = reconnect.error().code();
            continue;
          }
        }
      }

      response = SendCommand(command, &error_code);
      if (!IsWaitReadyRetryableResponse(response, error_code)) {
        break;
      }
      if (config_.wait_ready && MayHaveRun(response, error_code) && !IsSafeToResend(command)) {
        PrintResponse(response);
        std::cerr << "Not sending the command again: it may have run before the connection was lost\n";
        return kExitFailure;
      }
    }
    PrintResponse(response);
    if (config_.wait_ready) {
      if (InfoNeedsOperatorAction(response)) {
        return kExitFailure;
      }
      // A not-ready reply is a failure once the retry budget is exhausted.
      if (IsWaitReadyRetryableResponse(response, error_code)) {
        std::cerr << "Server did not become ready after " << max_attempts << " attempts\n";
        return kExitFailure;
      }
    }
    return ExitCodeForSingleCommandResponse(response);
  }

 private:
  /**
   * @brief Detect commands that should not be added to readline history
   *        (no point storing 'help', 'quit', empty lines, etc.).
   */
  static bool IsTrivialCommand(const std::string& line) { return line == "help" || line == "quit" || line == "exit"; }

  static void PrintConnectionHints(const std::string& message, uint16_t port) {
    if (message.find("Connection refused") != std::string::npos) {
      std::cerr << "\nPossible reasons:\n"
                << "  1. MygramDB server is not running\n"
                << "  2. Wrong address or port (check config.yaml - default port is " << kDefaultPort << ")\n"
                << "  3. Server has just started and is not yet listening (for example, while restoring a dump)\n"
                << "\nTo check server status:\n"
                << "  ps aux | grep mygramdb\n"
                << "  lsof -i -P | grep LISTEN | grep " << port << "\n";
    } else if (message.find("Operation timed out") != std::string::npos ||
               message.find("timed out") != std::string::npos) {
      std::cerr << "\nServer is not responding. Check if the server is running and network is accessible.\n";
    } else if (message.find("Network is unreachable") != std::string::npos ||
               message.find("No route to host") != std::string::npos) {
      std::cerr << "\nNetwork is unreachable. Check hostname and network connectivity.\n";
    } else if (message.find("Failed to resolve host") != std::string::npos) {
      std::cerr << "\nHostname resolution failed. Check the host name and DNS configuration.\n";
    } else if (message.find("No such file or directory") != std::string::npos) {
      std::cerr << "\nUnix socket not found. Verify the server is running and the path is correct.\n";
    }
  }

 public:
  /** Print the interactive command reference. */
  static void PrintHelp() {
    std::cout << "Commands are sent to the server verbatim; quote search text yourself where needed.\n"
              << '\n'
              << "Available commands:\n"
              << "  SEARCH <db.table> [<text>] [(AND|OR|NOT) <term>...] [FILTER <col=val>...]\n"
              << "         [SORT [BY] <col>|ASC|DESC] [LIMIT <n>] [OFFSET <n>]\n"
              << "         [HIGHLIGHT [TAG <open> <close>] [SNIPPET_LEN <n>] [MAX_FRAGMENTS <n>]]\n"
              << "         [FUZZY [1|2]]\n"
              << "  COUNT <db.table> [<text>] [(AND|OR|NOT) <term>...] [FILTER <col=val>...]\n"
              << "  GET <db.table> <primary_key>\n"
              << "  INFO              - Show server statistics\n"
              << "  CONFIG HELP [<path>]|SHOW [<path>]|VERIFY <file>\n"
              << "                    - Describe, show or check configuration\n"
              << "  SET <variable> = <value> [, ...]         - Change runtime variables\n"
              << "  SHOW VARIABLES [LIKE <pattern>]         - Show runtime variables\n"
              << "  FACET <db.table> <column> [text] [FILTER <col=val>...] [LIMIT <n>]\n"
              << "                    - Compute facet counts\n"
              << "  REPLICATION STATUS|STOP|START\n"
              << "  DEBUG ON|OFF      - Toggle per-connection debug output\n"
              << "  OPTIMIZE [db.table]  - Compact posting lists for one or all tables\n"
              << "  CACHE STATS|CLEAR [db.table]|ENABLE|DISABLE\n"
              << "  DUMP SAVE|LOAD|VERIFY|INFO|STATUS\n"
              << "  SYNC <db.table>|STOP [db.table]|STATUS\n"
              << "  AUTH <token>      - Unlock administrative commands on this connection\n"
              << '\n'
              << "Query syntax examples:\n"
              << "  SEARCH app.threads golang                          # Simple search\n"
              << "  SEARCH app.threads (golang OR python) AND tutorial # Boolean query\n"
              << "  SEARCH app.threads golang SORT DESC LIMIT 10       # With sorting\n"
              << "  SEARCH app.threads golang SORT BY created_at ASC   # Sort by column\n"
              << '\n'
              << "Other commands:\n"
              << "  quit/exit - Exit the client\n"
              << "  help - Show this help\n";
  }

 private:
  Config config_;
  std::unique_ptr<lib::MygramClient> client_;
};

// =============================================================================
// Argument parsing
// =============================================================================

void PrintUsage(const char* program_name) {
  std::cout << "Usage: " << program_name << " [OPTIONS] [COMMAND]\n"
            << '\n'
            << "COMMAND is sent to the server verbatim; quote search text yourself where needed.\n"
            << '\n'
            << "Options:\n"
            << "  -h HOST         Server hostname (default: 127.0.0.1)\n"
            << "  -p PORT         Server port (default: " << kDefaultPort << ")\n"
            << "  -s SOCKET_PATH  Unix domain socket path (overrides -h/-p)\n"
            << "  --timeout MS    Command timeout (default: " << kInteractiveTimeoutMs
            << "; long operations: " << kLongOperationTimeoutMs << ")\n"
            << "  --connect-timeout MS  Connection timeout (default: " << kInteractiveTimeoutMs << ")\n"
            << "  --retry N       Retry connection N times if refused (default: 0)\n"
            << "  --retry-interval SEC  Seconds between retries (default: 3)\n"
            << "  --wait-ready    Keep retrying until server is ready (default: " << kMaxWaitReadyRetries
            << " retries)\n"
            << "  --version       Show client version and exit\n"
            << "  --help          Show this help\n"
            << '\n'
            << "Examples:\n"
            << "  " << program_name << "                          # Interactive mode\n"
            << "  " << program_name << " -h localhost -p " << kDefaultPort
            << "    # Connect to specific server (hostnames supported)\n"
            << "  " << program_name << " --retry 5 INFO           # Retry connection 5 times if refused\n"
            << "  " << program_name << " --wait-ready INFO        # Wait until server is ready\n"
            << "  " << program_name << " SEARCH app.articles hello # Execute single command\n"
            << "  " << program_name << " -s /tmp/mygramdb.sock INFO # Connect via Unix socket\n";
}

void PrintVersion() {
  std::cout << "mygram-cli " << ::mygramdb::Version::FullString() << '\n';
}

struct ParseResult {
  Config config;
  std::vector<std::string> command_args;
  bool exit_now = false;
  int exit_code = 0;
};

// NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays) -- standard main()-style signature
ParseResult ParseArguments(int argc, char* argv[]) {
  ParseResult result;
  for (int i = 1; i < argc; ++i) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    std::string arg(argv[i]);

    if (arg == "--help") {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      PrintUsage(argv[0]);
      result.exit_now = true;
      return result;
    }
    if (arg == "--version" || arg == "-V") {
      PrintVersion();
      result.exit_now = true;
      return result;
    }
    if (arg == "-h") {
      if (i + 1 >= argc) {
        std::cerr << "Error: -h requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      result.config.host = argv[++i];
    } else if (arg == "-p") {
      if (i + 1 >= argc) {
        std::cerr << "Error: -p requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      auto port_result = ParsePort(argv[++i]);
      if (!port_result.ok) {
        std::cerr << "Error: " << port_result.error << '\n';
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      result.config.port = port_result.port;
    } else if (arg == "-s") {
      if (i + 1 >= argc) {
        std::cerr << "Error: -s requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      result.config.socket_path = argv[++i];
      if (result.config.socket_path.empty()) {
        std::cerr << "Error: -s requires a non-empty path\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
    } else if (arg == "--timeout") {
      if (i + 1 >= argc) {
        std::cerr << "Error: --timeout requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      auto timeout = mygram::utils::ParseNumeric<uint32_t>(argv[++i]);
      if (!timeout.has_value() || *timeout == 0) {
        std::cerr << "Error: --timeout value must be a positive integer number of milliseconds\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      result.config.timeout_ms = *timeout;
      result.config.dump_save_timeout_ms = *timeout;
      result.config.dump_load_timeout_ms = *timeout;
      result.config.dump_verify_timeout_ms = *timeout;
      result.config.optimize_timeout_ms = *timeout;
    } else if (arg == "--connect-timeout") {
      if (i + 1 >= argc) {
        std::cerr << "Error: --connect-timeout requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      auto timeout = mygram::utils::ParseNumeric<uint32_t>(argv[++i]);
      if (!timeout.has_value() || *timeout == 0) {
        std::cerr << "Error: --connect-timeout value must be a positive integer number of milliseconds\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      result.config.connect_timeout_ms = *timeout;
    } else if (arg == "--retry") {
      if (i + 1 >= argc) {
        std::cerr << "Error: --retry requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      auto count = mygram::utils::ParseNumeric<int32_t>(argv[++i]);
      if (!count.has_value() || *count < 0) {
        std::cerr << "Error: --retry value must be a non-negative integer\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      result.config.retry_count = *count;
      result.config.retry_count_explicit = true;
    } else if (arg == "--retry-interval") {
      if (i + 1 >= argc) {
        std::cerr << "Error: --retry-interval requires an argument\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      auto interval = mygram::utils::ParseNumeric<int32_t>(argv[++i]);
      if (!interval.has_value() || *interval < 0) {
        std::cerr << "Error: --retry-interval value must be a non-negative integer\n";
        result.exit_now = true;
        result.exit_code = 1;
        return result;
      }
      result.config.retry_interval = *interval;
    } else if (arg == "--wait-ready") {
      result.config.wait_ready = true;
    } else {
      // First non-option arg starts the command
      for (int j = i; j < argc; ++j) {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        result.command_args.emplace_back(argv[j]);
      }
      result.config.interactive = false;
      break;
    }
  }
  if (result.config.wait_ready && !result.config.retry_count_explicit) {
    result.config.retry_count = kMaxWaitReadyRetries;
  }
  return result;
}

}  // namespace

/// @return @p status, or failure when what the command printed could not be written.
static int StatusAfterOutput(int status) {
  if (std::cout.flush()) {
    return status;
  }
  std::cerr << "Failed to write to standard output\n";
  return 1;
}

int main(int argc, char* argv[]) {
  // Ignore SIGPIPE so a broken connection raises an errno (EPIPE) instead of
  // silently killing the process during send().
  signal(SIGPIPE, SIG_IGN);

  ParseResult parsed = ParseArguments(argc, argv);
  if (parsed.exit_now) {
    return StatusAfterOutput(parsed.exit_code);
  }

  MygramClient client(parsed.config);
  if (!client.Connect()) {
    return 1;
  }

  if (parsed.config.interactive) {
    return StatusAfterOutput(client.RunInteractive());
  }
  return StatusAfterOutput(client.RunSingleCommand(JoinArgsForCommand(parsed.command_args)));
}
