/**
 * @file mygram_cli_completion_test.cpp
 * @brief Tests for mygram-cli tab completion, which only exists with readline.
 *
 * Built as its own binary because HAVE_READLINE also replaces the interactive
 * prompt, which the main CLI test asserts in its no-readline form. As there,
 * the CLI source is included directly with main() renamed.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <string>
#include <vector>

// Rename main() to avoid clashing with gtest's main.
#define main cli_main
#include "cli/mygram-cli.cpp"  // NOLINT(bugprone-suspicious-include)
#undef main

namespace {

/// Drive completion for one input line and return the keyword set it offered.
std::vector<std::string> CompletionKeywordsFor(std::string line) {
  rl_line_buffer = line.data();
  current_keywords.clear();
  char** matches = CommandCompletion("", static_cast<int>(line.size()), static_cast<int>(line.size()));
  if (matches != nullptr) {
    for (char** match = matches; *match != nullptr; ++match) {
      // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory) - readline uses malloc
      free(*match);
    }
    // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory) - readline uses malloc
    free(matches);
  }
  return current_keywords;
}

}  // namespace

TEST(CliCompletionTest, SearchContextOffersEveryClauseTheServerAccepts) {
  // Discovering the protocol through the CLI must not make a clause the parser
  // accepts look like an HTTP-only feature.
  const auto keywords = CompletionKeywordsFor("SEARCH app.threads golang ");
  for (const auto* clause : {"AND", "OR", "NOT", "FILTER", "SORT", "LIMIT", "OFFSET", "HIGHLIGHT", "FUZZY"}) {
    EXPECT_NE(std::find(keywords.begin(), keywords.end(), clause), keywords.end())
        << "SEARCH clause missing from tab completion: " << clause;
  }
}

TEST(CliCompletionTest, SortContextStillOffersOnlySortKeywords) {
  const auto keywords = CompletionKeywordsFor("SEARCH app.threads golang SORT ");
  EXPECT_EQ(keywords, (std::vector<std::string>{"BY", "ASC", "DESC"}));
}

TEST(CliCompletionTest, SubcommandContextIgnoresLetterCase) {
  EXPECT_EQ(CompletionKeywordsFor("show variables "), (std::vector<std::string>{"LIKE"}));
  rl_attempted_completion_over = 1;
  (void)CompletionKeywordsFor("dump save ");
  EXPECT_EQ(rl_attempted_completion_over, 0) << "a dump path must fall through to filename completion";
}

TEST(CliCompletionTest, SortIsTheOnlyOrderingKeyword) {
  // The server answers ORDER with an error that points at SORT.
  const auto keywords = CompletionKeywordsFor("SEARCH app.threads golang ORDER ");
  EXPECT_NE(std::find(keywords.begin(), keywords.end(), "SORT"), keywords.end());
}

TEST(CliCompletionTest, TableAndSubcommandArgumentsAreOffered) {
  available_tables = {"app.threads"};
  for (const auto* line : {"OPTIMIZE ", "cache clear ", "SYNC stop ", "GET ", "FACET "}) {
    EXPECT_EQ(CompletionKeywordsFor(line), available_tables) << line;
  }
  available_tables.clear();
  EXPECT_EQ(CompletionKeywordsFor("CONFIG "), (std::vector<std::string>{"HELP", "SHOW", "VERIFY"}));
  const auto facet = CompletionKeywordsFor("FACET app.threads status ");
  EXPECT_NE(std::find(facet.begin(), facet.end(), "FILTER"), facet.end());
  EXPECT_NE(std::find(facet.begin(), facet.end(), "OFFSET"), facet.end());
}
