/**
 * @file mygram_cli_completion.cpp
 * @brief Tab completion of the command-line client
 */

#include "cli/mygram_cli_completion.h"

#include <readline/readline.h>
#include <strings.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <sstream>

#include "utils/string_utils.h"

namespace mygramdb::cli {

using mygram::utils::ToUpper;

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::vector<std::string> current_keywords;

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
std::vector<std::string> available_tables;

namespace {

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

}  // namespace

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
    current_keywords = {"AND", "OR", "NOT", "FILTER", "LIMIT", "OFFSET"};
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

}  // namespace mygramdb::cli
