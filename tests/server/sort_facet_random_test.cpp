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
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/handlers/facet_handler.h"
#include "server/handlers/search_handler.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"
#include "support/handler_context.h"
#include "support/random_query.h"

namespace mygramdb::server {
namespace {

using mygramdb::testing::Expression;
using mygramdb::testing::RandomSource;

constexpr const char* kTableKey = "db.t";
constexpr uint32_t kDefaultSeeds = 32;
constexpr int kStepsPerSeed = 40;

struct Row {
  storage::DocId doc_id = 0;
  std::string text;
  std::optional<int64_t> number;
  std::optional<std::string> label;
  std::optional<double> ratio;

  [[nodiscard]] storage::FilterMap Filters() const {
    storage::FilterMap filters;
    filters["number"] = number ? storage::FilterValue(*number) : storage::FilterValue(std::monostate{});
    filters["label"] = label ? storage::FilterValue(*label) : storage::FilterValue(std::monostate{});
    filters["ratio"] = ratio ? storage::FilterValue(*ratio) : storage::FilterValue(std::monostate{});
    return filters;
  }
};

using Rows = std::map<std::string, Row>;

/// Negative integers by value, then the rest by bytes with non-negative integers zero-padded to 20 digits.
std::tuple<bool, int64_t, std::string> PrimaryKeyOrder(const std::string& key) {
  constexpr size_t kPaddedDigits = 20;
  const bool negative = key.front() == '-';
  const std::string digits = key.substr(negative ? 1 : 0);
  if (digits.find_first_not_of("0123456789") != std::string::npos) {
    return {true, 0, key};
  }
  if (negative) {
    return {false, std::stoll(key), ""};
  }
  return {true, 0, std::string(kPaddedDigits - digits.size(), '0') + digits};
}

enum class KeyStyle { kAscending, kSignedIntegers, kIntegersAndStrings };

/// The table under test and the rows it should hold.
class Table {
 public:
  explicit Table(RandomSource& random)
      : random_(random), key_style_(static_cast<KeyStyle>(random.Below(3))), context_(MakeTableContext(random)) {
    config_.memory.verify_text = "all";
    config_.cache.enabled = true;
    config_.cache.min_query_cost_ms = 0.0;
    config_.tables.push_back(context_->config);
    const auto& settings = context_->config;
    cache::NgramConfigMap ngrams;
    ngrams[kTableKey] =
        cache::NgramConfig{settings.ngram_size, settings.kanji_ngram_size, settings.cross_boundary_ngrams};
    cache_ = std::make_unique<cache::CacheManager>(config_.cache, std::move(ngrams));
    catalog_ =
        std::make_unique<TableCatalog>(std::unordered_map<std::string, TableContext*>{{kTableKey, context_.get()}});
    handler_context_ = std::make_unique<HandlerContext>(mygramdb::testing::MakeHandlerContext(
        stats_, &config_, "/tmp", loading_, saving_, optimizing_, replication_paused_));
    handler_context_->table_catalog = catalog_.get();
    handler_context_->cache_manager = cache_.get();
  }

  [[nodiscard]] const Rows& rows() const { return rows_; }
  [[nodiscard]] uint64_t cache_hits() const { return cache_->GetStatistics().cache_hits; }

  void Add() {
    const std::string key = NewKey();
    if (rows_.count(key) != 0) {
      return;
    }
    Row row = NewRow();
    const auto doc_id = context_->doc_store->AddDocument(key, row.Filters(), row.text);
    ASSERT_TRUE(doc_id.has_value());
    row.doc_id = *doc_id;
    context_->index->AddDocument(row.doc_id, row.text);
    cache_->Invalidate(kTableKey, "", row.text);
    rows_[key] = row;
  }

  void Update() {
    Row& row = AnyRow()->second;
    Row updated = NewRow();
    updated.doc_id = row.doc_id;
    context_->index->UpdateDocument(row.doc_id, row.text, updated.text);
    ASSERT_TRUE(context_->doc_store->UpdateDocument(row.doc_id, updated.Filters(), updated.text, updated.text));
    cache_->Invalidate(kTableKey, row.text, updated.text, /*filter_changed=*/true);
    row = updated;
  }

  void Remove() {
    const auto row = AnyRow();
    context_->index->RemoveDocument(row->second.doc_id, row->second.text);
    ASSERT_TRUE(context_->doc_store->RemoveDocument(row->second.doc_id));
    cache_->Invalidate(kTableKey, row->second.text, "");
    rows_.erase(row);
  }

  template <typename Handler>
  std::string Answer(const std::string& command) {
    query::QueryParser parser;
    const auto query = parser.Parse(command);
    if (!query) {
      return "not parsed: " + query.error().message();
    }
    ConnectionContext connection;
    return Handler(*handler_context_).Handle(*query, connection);
  }

 private:
  static std::unique_ptr<TableContext> MakeTableContext(RandomSource& random) {
    auto context = std::make_unique<TableContext>();
    context->name = "t";
    context->config.name = "t";
    context->config.database = "db";
    context->config.primary_key = "id";
    context->config.ngram_size = random.Between(1, 3);
    context->config.kanji_ngram_size = random.Between(1, 3);
    context->config.cross_boundary_ngrams = random.OneIn(2);
    context->index = std::make_unique<index::Index>(context->config.ngram_size, context->config.kanji_ngram_size, 0.18,
                                                    context->config.cross_boundary_ngrams);
    context->doc_store = std::make_unique<storage::DocumentStore>();
    return context;
  }

  std::string NewKey() {
    const std::string number = std::to_string(random_.Below(3000));
    switch (key_style_) {
      case KeyStyle::kAscending:
        return std::to_string(++last_key_);
      case KeyStyle::kSignedIntegers:
        return random_.OneIn(3) ? "-" + std::to_string(random_.Between(1, 3000))
                                : std::string(random_.Below(3), '0') + number;
      case KeyStyle::kIntegersAndStrings:
        return random_.Of<std::string>({"", "", "k", "A", "0x", "9z"}) + number;
    }
    return number;
  }

  Row NewRow() {
    Row row;
    row.text = context_->index->NormalizeText(mygramdb::testing::RandomText(random_));
    if (!random_.OneIn(4)) {
      row.number = random_.Between(-3, 3);
    }
    if (!random_.OneIn(4)) {
      row.label = random_.Of<std::string>({"x", "y", "X", "xy", "猫", "10", "9"});
    }
    if (!random_.OneIn(4)) {
      row.ratio = random_.Between(-4, 4) * 0.5;
    }
    return row;
  }

  Rows::iterator AnyRow() { return std::next(rows_.begin(), static_cast<std::ptrdiff_t>(random_.Below(rows_.size()))); }

  RandomSource& random_;
  KeyStyle key_style_;
  std::unique_ptr<TableContext> context_;
  config::Config config_;
  std::unique_ptr<cache::CacheManager> cache_;
  std::unique_ptr<TableCatalog> catalog_;
  ServerStats stats_;
  std::atomic<bool> loading_{false};
  std::atomic<bool> saving_{false};
  std::atomic<bool> optimizing_{false};
  std::atomic<bool> replication_paused_{false};
  std::unique_ptr<HandlerContext> handler_context_;
  Rows rows_;
  int last_key_ = 0;
};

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

struct Page {
  size_t offset = 0;
  size_t limit = 1000;

  [[nodiscard]] std::string Clause() const {
    return " LIMIT " + std::to_string(limit) + (offset == 0 ? "" : " OFFSET " + std::to_string(offset));
  }
};

Page RandomPage(RandomSource& random) {
  return random.OneIn(2) ? Page{} : Page{random.Below(12), 1 + random.Below(12)};
}

struct Sort {
  const char* column;
  int (*compare)(const std::pair<std::string, Row>&, const std::pair<std::string, Row>&);
};

template <typename T>
int Compare(const T& lhs, const T& rhs) {
  return lhs < rhs ? -1 : (rhs < lhs ? 1 : 0);
}

/// An empty column asks for the default order. A NULL sorts below every value, as std::optional does.
const std::vector<Sort>& Sorts() {
  static constexpr auto kByPrimaryKey = [](const auto& lhs, const auto& rhs) {
    return Compare(PrimaryKeyOrder(lhs.first), PrimaryKeyOrder(rhs.first));
  };
  static const std::vector<Sort> kSorts = {
      {"", kByPrimaryKey},
      {"id", kByPrimaryKey},
      {"number", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.number, rhs.second.number); }},
      {"label", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.label, rhs.second.label); }},
      {"ratio", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.ratio, rhs.second.ratio); }},
  };
  return kSorts;
}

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
  std::sort(rows.begin(), rows.end(), [&](const auto& lhs, const auto& rhs) {
    int order = sort.compare(lhs, rhs);
    if (order == 0) {
      order = Compare(lhs.second.doc_id, rhs.second.doc_id);
    }
    return ascending ? order < 0 : order > 0;
  });
  std::string expected = "OK RESULTS " + std::to_string(rows.size());
  for (size_t i = page.offset; i < std::min(rows.size(), page.offset + page.limit); ++i) {
    expected += " " + rows[i].first;
  }
  EXPECT_EQ(table.Answer<SearchHandler>(command), expected) << command;
}

/// The values of a facet reply must be the model's, each once, by descending count.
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
  std::vector<uint64_t> ranked;
  for (const auto& [value, count] : counts) {
    ranked.push_back(count);
  }
  std::sort(ranked.rbegin(), ranked.rend());
  const size_t first = std::min(page.offset, ranked.size());
  const size_t last = std::min(ranked.size(), page.offset + page.limit);

  const std::string reply = table.Answer<FacetHandler>(command);
  SCOPED_TRACE(command + "\n" + reply);
  std::istringstream lines(reply);
  std::string line;
  std::getline(lines, line);
  EXPECT_EQ(line, "OK FACET " + std::to_string(last - first) + " " + std::to_string(ranked.size()) + "\r");
  size_t rank = first;
  while (std::getline(lines, line) && line.find('\t') != std::string::npos) {
    ASSERT_LT(rank, last);
    const size_t tab = line.find('\t');
    const auto value = counts.find(line.substr(0, tab));
    ASSERT_NE(value, counts.end()) << "unknown or repeated value: " << line;
    EXPECT_EQ(line.substr(tab + 1), std::to_string(value->second) + "\r");
    EXPECT_EQ(value->second, ranked[rank]);
    counts.erase(value);
    ++rank;
  }
  EXPECT_EQ(rank, last);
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
      switch (random.Below(6)) {
        case 0:
          table.Add();
          break;
        case 1:
          table.Update();
          break;
        case 2:
          table.Remove();
          break;
        default:
          break;
      }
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
