/**
 * @file sort_facet_random_test.cpp
 * @brief Random SEARCH ... SORT and FACET commands answer as a plain model of the table does
 *
 * Commands go through the real parser and handlers, with the cache on and rows
 * added, updated and removed in between. The model filters and sorts the rows
 * themselves. SORT _score and HIGHLIGHT are not covered. Seeds are fixed;
 * MYGRAMDB_SORT_FACET_RANDOM_SEEDS raises how many of them run.
 */

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "server/handlers/facet_handler.h"
#include "server/handlers/search_handler.h"
#include "support/random_query.h"
#include "support/random_table.h"

namespace mygramdb::server {
namespace {

using mygramdb::testing::CheckFacetReply;
using mygramdb::testing::Expression;
using mygramdb::testing::Page;
using mygramdb::testing::RandomPage;
using mygramdb::testing::RandomSource;
using mygramdb::testing::Row;
using mygramdb::testing::Rows;
using mygramdb::testing::Sort;
using mygramdb::testing::SortRows;
using mygramdb::testing::Sorts;
using mygramdb::testing::Table;

constexpr uint32_t kDefaultSeeds = 32;
constexpr int kStepsPerSeed = 40;

struct Condition {
  const char* clause;
  bool (*holds)(const Row&);
};

const std::vector<Condition>& Conditions() {
  static const std::vector<Condition> kConditions = {
      {"", [](const Row&) { return true; }},
      {" FILTER number = 1", [](const Row& row) { return row.number == 1; }},
      {" FILTER number > 0", [](const Row& row) { return row.number.has_value() && *row.number > 0; }},
      {" FILTER number IS NULL", [](const Row& row) { return !row.number.has_value(); }},
      {" FILTER label = x", [](const Row& row) { return row.label == "x"; }},
  };
  return kConditions;
}

/// A row restriction that is asked again and again while the rows change.
struct Selection {
  std::optional<Expression> expression;  ///< none = every row, which only FACET can ask for
  std::string text;
  Condition condition;

  [[nodiscard]] std::vector<std::pair<std::string, Row>> Of(const Rows& rows) const {
    std::vector<std::pair<std::string, Row>> selected;
    std::copy_if(rows.begin(), rows.end(), std::back_inserter(selected), [&](const auto& entry) {
      return condition.holds(entry.second) && (!expression || expression->Matches(entry.second.text));
    });
    return selected;
  }
};

void CheckSearch(Table& table, const Selection& selection, RandomSource& random) {
  const Sort& sort = random.Of(Sorts());
  const bool ascending = *sort.column != '\0' && random.OneIn(2);
  const Page page = RandomPage(random);
  std::string command = "SEARCH t " + selection.text + selection.condition.clause;
  if (*sort.column != '\0') {
    command += std::string(" SORT ") + sort.column + (ascending ? " ASC" : " DESC");
  }
  command += page.Clause();

  auto rows = selection.Of(table.rows());
  SortRows(rows, sort, ascending);
  std::string expected = "OK RESULTS " + std::to_string(rows.size());
  for (size_t i = page.offset; i < std::min(rows.size(), page.offset + page.limit); ++i) {
    expected += " " + rows[i].first;
  }
  EXPECT_EQ(table.Answer<SearchHandler>(command), expected) << command;
}

void CheckFacet(Table& table, const Selection& selection, RandomSource& random) {
  const bool by_label = random.OneIn(2);
  const Page page = RandomPage(random);
  const std::string command = std::string("FACET t ") + (by_label ? "label" : "number") +
                              (selection.expression ? " " + selection.text : "") + selection.condition.clause +
                              page.Clause();
  std::map<std::string, uint64_t> counts;
  for (const auto& [key, row] : selection.Of(table.rows())) {
    if (by_label ? row.label.has_value() : row.number.has_value()) {
      ++counts[by_label ? *row.label : std::to_string(*row.number)];
    }
  }
  CheckFacetReply(command, table.Answer<FacetHandler>(command), counts, page);
}

std::vector<Selection> RandomSelections(RandomSource& random) {
  constexpr size_t kSelections = 6;
  std::vector<Selection> selections;
  while (selections.size() < kSelections) {
    Selection selection{std::nullopt, "", random.Of(Conditions())};
    if (!random.OneIn(5)) {
      selection.expression = mygramdb::testing::RandomExpression(random, 2);
      selection.text = mygramdb::testing::Render(*selection.expression, random);
    }
    selections.push_back(std::move(selection));
  }
  return selections;
}

TEST(SortFacetRandomTest, RepliesAreThoseOfTheModel) {
  spdlog::set_level(spdlog::level::off);
  // Both sides of the size at which the sorter precomputes its keys.
  constexpr int kSmallTable = 30;
  constexpr int kLargeTable = 300;
  uint64_t cache_hits = 0;
  size_t rows_selected = 0;
  const uint32_t seeds = mygramdb::testing::SeedCount("MYGRAMDB_SORT_FACET_RANDOM_SEEDS", kDefaultSeeds);
  for (uint32_t seed = 0; seed < seeds; ++seed) {
    SCOPED_TRACE("seed " + std::to_string(seed));
    RandomSource random(seed);
    Table table(random);
    for (int left = seed % 4 == 0 ? kLargeTable : kSmallTable; left > 0; --left) {
      table.Add();
    }
    const std::vector<Selection> selections = RandomSelections(random);
    for (int step = 0; step < kStepsPerSeed; ++step) {
      SCOPED_TRACE("step " + std::to_string(step));
      table.ChangeAtRandom();
      const Selection& selection = random.Of(selections);
      rows_selected += selection.Of(table.rows()).size();
      if (selection.expression) {
        CheckSearch(table, selection, random);
      }
      CheckFacet(table, selection, random);
      if (::testing::Test::HasFailure()) {
        return;
      }
    }
    cache_hits += table.cache_hits();
  }
  EXPECT_GT(cache_hits, seeds) << "too few replies came from the cache to test its invalidation";
  EXPECT_GT(rows_selected, seeds * kStepsPerSeed) << "too few commands selected anything";
}

}  // namespace
}  // namespace mygramdb::server
