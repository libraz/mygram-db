/**
 * @file match_modes_random_test.cpp
 * @brief Random FUZZY, synonym and verify_text searches find the rows a plain model allows
 *
 * The model reads the stored texts and knows no n-grams, so where a mode's answer
 * depends on them it gives a range: rows that must be found, and rows that may be.
 * SORT is checked together with FUZZY, and FACET together with synonyms. SORT _score
 * and HIGHLIGHT are not covered. Seeds are fixed; MYGRAMDB_MATCH_MODES_RANDOM_SEEDS
 * raises how many of them run.
 */

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "server/handlers/facet_handler.h"
#include "server/handlers/search_handler.h"
#include "support/random_query.h"
#include "support/random_table.h"
#include "utils/string_utils.h"

namespace mygramdb::server {
namespace {

using mygramdb::testing::Expression;
using mygramdb::testing::RandomSource;
using mygramdb::testing::Row;
using mygramdb::testing::Table;

constexpr uint32_t kDefaultSeeds = 24;
constexpr int kRowsPerTable = 40;
constexpr int kStepsPerSeed = 40;
constexpr const char* kEveryRow = " LIMIT 1000";

bool Contains(const std::string& text, const std::string& term) {
  return text.find(term) != std::string::npos;
}

bool IsAscii(const std::string& text) {
  return std::all_of(text.begin(), text.end(), [](char byte) { return static_cast<unsigned char>(byte) < 0x80; });
}

using Characters = std::vector<std::string>;

Characters SplitCharacters(const std::string& text) {
  Characters characters;
  for (const char byte : text) {
    if ((static_cast<unsigned char>(byte) & 0xC0) == 0x80) {
      characters.back() += byte;
    } else {
      characters.emplace_back(1, byte);
    }
  }
  return characters;
}

size_t EditDistance(const Characters& lhs, const Characters& rhs) {
  std::vector<std::vector<size_t>> distance(lhs.size() + 1, std::vector<size_t>(rhs.size() + 1));
  for (size_t i = 0; i <= lhs.size(); ++i) {
    for (size_t j = 0; j <= rhs.size(); ++j) {
      distance[i][j] = i == 0 || j == 0 ? i + j
                                        : std::min({distance[i - 1][j] + 1, distance[i][j - 1] + 1,
                                                    distance[i - 1][j - 1] + (lhs[i - 1] == rhs[j - 1] ? 0 : 1)});
    }
  }
  return distance[lhs.size()][rhs.size()];
}

/// Whether an ASCII word, or any run of characters in another word, is within @p edits of @p term.
bool IsWithinEdits(const std::string& text, const std::string& term, size_t edits) {
  const Characters wanted = SplitCharacters(term);
  std::istringstream words(text);
  std::string word;
  while (words >> word) {
    const Characters characters = SplitCharacters(word);
    if (IsAscii(word)) {
      if (EditDistance(characters, wanted) <= edits) {
        return true;
      }
      continue;
    }
    for (auto first = characters.begin(); first != characters.end(); ++first) {
      for (auto last = first + 1;; ++last) {
        if (EditDistance({first, last}, wanted) <= edits) {
          return true;
        }
        if (last == characters.end()) {
          break;
        }
      }
    }
  }
  return false;
}

/// Whether a row has to be found, and whether it may be.
struct Verdict {
  bool required = false;
  bool allowed = false;
};

struct Search {
  Expression expression;
  std::string text;
  std::function<Verdict(const Row&)> judge;
};

Search MakeSearch(Expression expression, RandomSource& random) {
  std::string text = mygramdb::testing::Render(expression, random);
  return {std::move(expression), std::move(text), nullptr};
}

/// The primary keys of a SEARCH reply, in its order.
std::vector<std::string> FoundKeys(const std::string& reply) {
  std::istringstream words(reply);
  std::string ok;
  std::string results;
  size_t total = 0;
  words >> ok >> results >> total;
  EXPECT_EQ(ok + " " + results, "OK RESULTS") << reply;
  std::vector<std::string> keys;
  for (std::string key; words >> key;) {
    keys.push_back(key);
  }
  EXPECT_EQ(keys.size(), total) << reply;
  return keys;
}

std::vector<std::string> CheckSearch(Table& table, const Search& search, const std::string& clauses) {
  const std::string command = "SEARCH t " + search.text + clauses + kEveryRow;
  const std::vector<std::string> keys = FoundKeys(table.Answer<SearchHandler>(command));
  const std::set<std::string> found(keys.begin(), keys.end());
  EXPECT_EQ(found.size(), keys.size()) << command << ": a row was found twice";
  size_t known = 0;
  for (const auto& [key, row] : table.rows()) {
    const Verdict verdict = search.judge(row);
    const bool is_found = found.count(key) != 0;
    known += is_found ? 1 : 0;
    EXPECT_TRUE(is_found || !verdict.required) << command << ": did not find [" << row.text << "]";
    EXPECT_TRUE(!is_found || verdict.allowed) << command << ": found [" << row.text << "]";
  }
  EXPECT_EQ(known, found.size()) << command << ": found a row that is not in the table";
  return keys;
}

/// Runs @p check on tables that change between its calls, with searches that repeat so that the cache answers some.
template <typename MakeTable, typename MakeSearches, typename Check>
void ForEverySeed(const MakeTable& make_table, const MakeSearches& make_searches, const Check& check) {
  spdlog::set_level(spdlog::level::off);
  uint64_t cache_hits = 0;
  size_t rows_found = 0;
  const uint32_t seeds = mygramdb::testing::SeedCount("MYGRAMDB_MATCH_MODES_RANDOM_SEEDS", kDefaultSeeds);
  for (uint32_t seed = 0; seed < seeds; ++seed) {
    SCOPED_TRACE("seed " + std::to_string(seed));
    RandomSource random(seed);
    const auto table = make_table(random);
    const std::vector<Search> searches = make_searches(random, *table);
    while (table->rows().size() < static_cast<size_t>(kRowsPerTable)) {
      table->Add();
    }
    for (int step = 0; step < kStepsPerSeed; ++step) {
      SCOPED_TRACE("step " + std::to_string(step));
      table->ChangeAtRandom();
      rows_found += check(random, *table, random.Of(searches));
      if (::testing::Test::HasFailure()) {
        return;
      }
    }
    cache_hits += table->cache_hits();
  }
  EXPECT_GT(cache_hits, seeds) << "too few replies came from the cache to test its invalidation";
  EXPECT_GT(rows_found, seeds * kStepsPerSeed) << "too few searches found anything";
}

template <typename Make>
std::vector<Search> Several(const Make& make) {
  constexpr size_t kSearches = 8;
  std::vector<Search> searches;
  while (searches.size() < kSearches) {
    searches.push_back(make());
  }
  return searches;
}

/// How many n-grams of a term a text must share for FUZZY to consider it: one edit spoils at most the
/// longest n-gram's length of them, and one always has to be left.
bool SharesEnoughNgrams(Table& table, const Row& row, const std::string& term, size_t edits) {
  const auto& settings = table.settings();
  const auto generated = mygram::utils::GenerateQueryNgrams(term, settings.ngram_size, settings.kanji_ngram_size,
                                                            settings.cross_boundary_ngrams);
  const std::set<std::string> ngrams(generated.begin(), generated.end());
  size_t longest = 0;
  size_t shared = 0;
  for (const auto& ngram : ngrams) {
    longest = std::max(longest, SplitCharacters(ngram).size());
    const auto documents = table.index().SearchAnd({ngram});
    shared += std::binary_search(documents.begin(), documents.end(), row.doc_id) ? 1 : 0;
  }
  const size_t spoiled = longest * edits;
  return !ngrams.empty() && shared >= (ngrams.size() > spoiled ? ngrams.size() - spoiled : 1);
}

/// Every exact match is found and nothing beyond the edit distance is. A NOT removes exact matches only.
/// For a single term the n-grams a row must share are known too, which leaves one possible answer.
TEST(MatchModesRandomTest, FuzzyFindsExactMatchesAndNothingBeyondItsDistance) {
  ForEverySeed(
      [](RandomSource& random) { return std::make_unique<Table>(random); },
      [](RandomSource& random, Table& table) {
        return Several([&] {
          const size_t edits = 1 + random.Below(2);
          Expression expression = mygramdb::testing::RandomExpression(random, random.Between(0, 2));
          expression.ForEachTerm([&](std::string& term) { term = mygramdb::testing::RandomWord(random, 1, 6); });
          Search search = MakeSearch(expression, random);
          search.text += " FUZZY " + std::to_string(edits);
          search.judge = [expression, edits, &table](const Row& row) -> Verdict {
            const bool exact = expression.Matches(row.text);
            if (expression.kind == Expression::Kind::kTerm) {
              const bool found = exact || (IsWithinEdits(row.text, expression.term, edits) &&
                                           SharesEnoughNgrams(table, row, expression.term, edits));
              return {found, found};
            }
            return {exact, expression.Evaluate([&](const std::string& term, bool negated) {
                      return Contains(row.text, term) || (!negated && IsWithinEdits(row.text, term, edits));
                    })};
          };
          return search;
        });
      },
      [](RandomSource& random, Table& table, const Search& search) {
        const auto& sort = random.Of(mygramdb::testing::Sorts());
        const bool sorted = *sort.column != '\0';
        const bool ascending = sorted && random.OneIn(2);
        const std::string clause = sorted ? std::string(" SORT ") + sort.column + (ascending ? " ASC" : " DESC") : "";
        const std::vector<std::string> keys = CheckSearch(table, search, clause);
        std::vector<std::pair<std::string, Row>> rows;
        for (const auto& key : keys) {
          const auto row = table.rows().find(key);
          if (row != table.rows().end()) {
            rows.emplace_back(*row);
          }
        }
        mygramdb::testing::SortRows(rows, sort, ascending);
        std::vector<std::string> in_order;
        for (const auto& [key, row] : rows) {
          in_order.push_back(key);
        }
        EXPECT_EQ(keys, in_order) << search.text << clause;
        return keys.size();
      });
}

using SynonymGroups = std::vector<std::vector<std::string>>;

/// Groups of two or three words, no word in two of them.
SynonymGroups RandomSynonyms(RandomSource& random) {
  constexpr size_t kGroups = 5;
  std::set<std::string> used;
  SynonymGroups groups;
  while (groups.size() < kGroups) {
    std::vector<std::string> group;
    for (int left = random.Between(2, 3); left > 0;) {
      const std::string word = mygramdb::testing::RandomWord(random, 1, 4);
      if (used.insert(word).second) {
        group.push_back(word);
        --left;
      }
    }
    groups.push_back(std::move(group));
  }
  return groups;
}

/// A term stands for every word of its group, under a NOT as well, and FACET counts the same rows.
TEST(MatchModesRandomTest, SynonymsFindEveryWordOfTheGroup) {
  SynonymGroups groups;
  ForEverySeed(
      [&](RandomSource& random) {
        auto table = std::make_unique<Table>(random);
        groups = RandomSynonyms(random);
        table->LoadSynonyms(groups);
        return table;
      },
      [&](RandomSource& random, Table& /*table*/) {
        return Several([&] {
          Expression expression = mygramdb::testing::RandomExpression(random, random.Between(0, 2));
          expression.ForEachTerm(
              [&](std::string& term) { term = random.OneIn(3) ? term : random.Of(random.Of(groups)); });
          Search search = MakeSearch(expression, random);
          search.judge = [expression, groups](const Row& row) -> Verdict {
            const bool found = expression.Evaluate([&](const std::string& term, bool) {
              const auto group = std::find_if(groups.begin(), groups.end(), [&](const auto& words) {
                return std::find(words.begin(), words.end(), term) != words.end();
              });
              return group == groups.end() ? Contains(row.text, term)
                                           : std::any_of(group->begin(), group->end(), [&](const std::string& word) {
                                               return Contains(row.text, word);
                                             });
            });
            return {found, found};
          };
          return search;
        });
      },
      [](RandomSource& random, Table& table, const Search& search) {
        const size_t found = CheckSearch(table, search, "").size();
        mygramdb::testing::NamedRows matching;
        std::copy_if(table.rows().begin(), table.rows().end(), std::back_inserter(matching),
                     [&](const auto& entry) { return search.judge(entry.second).required; });
        const auto& facet = random.Of(mygramdb::testing::Facets());
        const std::string command = std::string("FACET t ") + facet.column + " " + search.text + kEveryRow;
        EXPECT_EQ(table.Answer<FacetHandler>(command), mygramdb::testing::FacetReply(facet.count(matching))) << command;
        return found;
      });
}

/// "ascii" gives exact answers to searches whose terms are all ASCII. Otherwise, and for every search under
/// "off", n-gram candidates are not compared with the texts: this shows only that a search without NOT loses
/// no match. It does not show that what is found matches, nor anything about NOT, which may drop a match.
TEST(MatchModesRandomTest, UnverifiedSearchesLoseNoMatch) {
  std::string verify_text;
  ForEverySeed(
      [&](RandomSource& random) {
        verify_text = random.OneIn(2) ? "off" : "ascii";
        return std::make_unique<Table>(random, verify_text);
      },
      [&](RandomSource& random, Table& /*table*/) {
        return Several([&] {
          Expression expression = mygramdb::testing::RandomExpression(random, random.Between(0, 2));
          bool verified = verify_text == "ascii";
          expression.ForEachTerm([&](const std::string& term) { verified = verified && IsAscii(term); });
          Search search = MakeSearch(expression, random);
          search.judge = [expression, verified](const Row& row) -> Verdict {
            const bool matches = expression.Matches(row.text);
            return verified ? Verdict{matches, matches} : Verdict{matches && !expression.HasNot(), true};
          };
          return search;
        });
      },
      [](RandomSource& /*random*/, Table& table, const Search& search) {
        return CheckSearch(table, search, "").size();
      });
}

}  // namespace
}  // namespace mygramdb::server
