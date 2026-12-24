/**
 * @file mygram_cli_completion.h
 * @brief Tab completion of the command-line client; compiled only with readline
 */

#pragma once

#include <string>
#include <vector>

namespace mygramdb::cli {

/// Keywords the last completion offered.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
extern std::vector<std::string> current_keywords;

/// Table names completion offers; empty until the client fetched them.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
extern std::vector<std::string> available_tables;

/// Completion callback of readline: the words that fit at @p start of the input line.
char** CommandCompletion(const char* text, int start, int end);

}  // namespace mygramdb::cli
