/**
 * @file binlog_apply_random_test.cpp
 * @brief Random row events leave a table equal to a plain model of it after every step
 *
 * The model keeps rows only and derives everything else from them: the n-grams
 * of each term, the BM25 totals, and what a search finds by substring. Seeds are
 * fixed; MYGRAMDB_APPLY_RANDOM_SEEDS raises how many of them run.
 */

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#ifdef USE_MYSQL

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/index.h"
#include "mysql/binlog_event_processor.h"
#include "server/search_pipeline.h"
#include "server/server_types.h"
#include "storage/document_store.h"

namespace mygramdb::mysql {
namespace {

constexpr const char* kTable = "articles";
constexpr int kKeyCount = 6;
constexpr size_t kMaxTextLength = 7;
constexpr size_t kMaxTermLength = 3;

/// A character as MySQL sends it, as normalization leaves it, and whether it is an ideograph.
struct Character {
  const char* raw;
  const char* normalized;
  bool ideograph;
};

const std::vector<Character>& Characters() {
  static const std::vector<Character> kCharacters = {
      {"a", "a", false},  {"B", "b", false},  {"b", "b", false},   {"Ｃ", "c", false},
      {"東", "東", true}, {"京", "京", true}, {"あ", "あ", false},
  };
  return kCharacters;
}

using Text = std::vector<size_t>;

std::string Raw(const Text& text) {
  std::string raw;
  for (const size_t character : text) {
    raw += Characters()[character].raw;
  }
  return raw;
}

std::string Normalized(const Text& text) {
  std::string normalized;
  for (const size_t character : text) {
    normalized += Characters()[character].normalized;
  }
  return normalized;
}

struct TableSettings {
  int ngram_size;
  int kanji_ngram_size;
  bool cross_boundary_ngrams;
  bool store_texts;
  bool required_filter;

  [[nodiscard]] std::string Describe() const {
    return "ngram_size " + std::to_string(ngram_size) + ", kanji_ngram_size " + std::to_string(kanji_ngram_size) +
           ", cross_boundary_ngrams " + std::to_string(cross_boundary_ngrams) + ", store_texts " +
           std::to_string(store_texts) + ", required_filter " + std::to_string(required_filter);
  }
};

/// Every combination but the required filter, which each seed draws.
std::vector<TableSettings> AllSettings() {
  std::vector<TableSettings> all;
  for (const int ngram_size : {1, 2, 3}) {
    for (const int kanji_ngram_size : {1, 2, 3}) {
      for (const bool cross_boundary_ngrams : {true, false}) {
        for (const bool store_texts : {true, false}) {
          all.push_back({ngram_size, kanji_ngram_size, cross_boundary_ngrams, store_texts, /*required_filter=*/false});
        }
      }
    }
  }
  return all;
}

std::set<std::string> Ngrams(const Text& text, const TableSettings& settings) {
  std::set<std::string> ngrams;
  for (size_t start = 0; start < text.size(); ++start) {
    const bool ideograph = Characters()[text[start]].ideograph;
    const size_t size = ideograph ? settings.kanji_ngram_size : settings.ngram_size;
    if (start + size > text.size()) {
      continue;
    }
    const Text ngram(text.begin() + static_cast<std::ptrdiff_t>(start),
                     text.begin() + static_cast<std::ptrdiff_t>(start + size));
    const bool spans_boundary = std::any_of(ngram.begin(), ngram.end(), [ideograph](size_t character) {
      return Characters()[character].ideograph != ideograph;
    });
    if (spans_boundary && !settings.cross_boundary_ngrams) {
      continue;
    }
    ngrams.insert(Normalized(ngram));
  }
  return ngrams;
}

struct Filters {
  int64_t status = 1;
  std::optional<std::string> category;
  int64_t rank = 0;
  double score = 0.0;

  [[nodiscard]] storage::FilterMap ToMap() const {
    storage::FilterMap map;
    map["status"] = status;
    map["category"] = category.has_value() ? storage::FilterValue(*category) : storage::FilterValue(std::monostate{});
    map["rank"] = rank;
    map["score"] = score;
    return map;
  }

  bool operator==(const Filters& other) const {
    return status == other.status && category == other.category && rank == other.rank && score == other.score &&
           std::signbit(score) == std::signbit(other.score);
  }
};

struct Row {
  Text text;
  Filters filters;

  bool operator==(const Row& other) const { return text == other.text && filters == other.filters; }
};

using Rows = std::map<std::string, Row>;

/// One row event as the source would describe it; no text is an afterimage without the text column.
struct Change {
  BinlogEventType type = BinlogEventType::INSERT;
  std::string key;
  std::string old_key;
  std::optional<Text> text;
  Filters filters;

  [[nodiscard]] BinlogEvent ToEvent() const {
    BinlogEvent event;
    event.type = type;
    event.ddl_type = type == BinlogEventType::DDL ? DDLType::kTruncate : DDLType::kUnknown;
    event.table_name = kTable;
    event.primary_key = key;
    event.primary_key_present = true;
    event.old_primary_key = old_key;
    event.old_primary_key_present = !old_key.empty();
    if (text.has_value()) {
      event.text = Raw(*text);
      event.text_state = text->empty() ? TextValueState::kNull : TextValueState::kPresent;
    }
    event.filters = filters.ToMap();
    return event;
  }

  [[nodiscard]] std::string Describe() const {
    static const std::map<BinlogEventType, std::string> kNames = {{BinlogEventType::INSERT, "INSERT "},
                                                                  {BinlogEventType::UPDATE, "UPDATE "},
                                                                  {BinlogEventType::DELETE, "DELETE "},
                                                                  {BinlogEventType::DDL, "TRUNCATE "}};
    return kNames.at(type) + (old_key.empty() ? "" : old_key + "->") + key + " text " +
           (text.has_value() ? "'" + Raw(*text) + "'" : "absent") + " status " + std::to_string(filters.status) +
           " category " + filters.category.value_or("NULL") + " rank " + std::to_string(filters.rank) + " score " +
           std::to_string(filters.score);
  }
};

/// The rows a table holds after each change, by the documented rules only.
class Model {
 public:
  explicit Model(bool required_filter) : required_filter_(required_filter) {}

  void Apply(const Change& change) {
    switch (change.type) {
      case BinlogEventType::DDL:
        rows_.clear();
        return;
      case BinlogEventType::DELETE:
        rows_.erase(change.key);
        return;
      case BinlogEventType::INSERT:
        if (Keeps(change.filters)) {
          rows_.emplace(change.key, Row{change.text.value_or(Text{}), change.filters});
        }
        return;
      default:
        break;
    }
    Text text;
    const bool key_changes = !change.old_key.empty() && change.old_key != change.key;
    const auto before = rows_.find(key_changes ? change.old_key : change.key);
    if (change.text.has_value()) {
      text = *change.text;
    } else if (before != rows_.end()) {
      text = before->second.text;
    }
    if (before != rows_.end()) {
      rows_.erase(before);
    }
    // A row already under the new key was put there by a later event of a replayed history.
    if (Keeps(change.filters)) {
      rows_.emplace(change.key, Row{text, change.filters});
    }
  }

  [[nodiscard]] const Rows& rows() const { return rows_; }
  [[nodiscard]] bool Keeps(const Filters& filters) const { return !required_filter_ || filters.status == 1; }

 private:
  bool required_filter_;
  Rows rows_;
};

struct Search {
  query::Query query;
  std::vector<Text> terms;
  std::vector<Text> excluded;
  /// Whether the model can tell what it finds; otherwise it is compared with the same search uncached.
  bool modelled = true;

  [[nodiscard]] bool Finds(const Row& row) const {
    const std::string text = Normalized(row.text);
    const auto contained = [&text](const Text& term) { return text.find(Normalized(term)) != std::string::npos; };
    return std::all_of(terms.begin(), terms.end(), contained) &&
           std::none_of(excluded.begin(), excluded.end(), contained) &&
           std::all_of(query.filters.begin(), query.filters.end(), [&row](const query::FilterCondition& filter) {
             return filter.column == "category" ? row.filters.category == filter.value
                                                : row.filters.rank >= std::stoll(filter.value);
           });
  }

  [[nodiscard]] std::string Describe() const {
    std::string description = "search '" + query.search_text + "'";
    for (const std::string& term : query.and_terms) {
      description += " AND '" + term + "'";
    }
    for (const std::string& term : query.not_terms) {
      description += " NOT '" + term + "'";
    }
    for (const auto& filter : query.filters) {
      description += " FILTER " + filter.column + " " + filter.value;
    }
    return description + (query.fuzzy_max_distance.has_value() ? " FUZZY" : "");
  }
};

/// Applies changes to a table and to its model and compares the two.
class Replica {
 public:
  Replica(const TableSettings& settings, std::vector<Search> searches)
      : settings_(settings), model_(settings.required_filter), searches_(std::move(searches)) {
    config_.memory.verify_text = "all";
    table_.name = kTable;
    table_.config.name = kTable;
    table_.config.primary_key = "id";
    table_.config.text_source.column = "content";
    table_.config.ngram_size = settings.ngram_size;
    table_.config.kanji_ngram_size = settings.kanji_ngram_size;
    table_.config.cross_boundary_ngrams = settings.cross_boundary_ngrams;
    if (settings.required_filter) {
      config::RequiredFilterConfig required;
      required.name = "status";
      required.type = "int";
      required.op = "=";
      required.value = "1";
      table_.config.required_filters.push_back(required);
    }
    table_.index = std::make_unique<index::Index>(settings.ngram_size, settings.kanji_ngram_size,
                                                  config_.memory.roaring_threshold, settings.cross_boundary_ngrams);
    table_.doc_store = std::make_unique<storage::DocumentStore>();
    table_.doc_store->SetStoreTexts(settings.store_texts);

    config::CacheConfig cache_config;
    cache_config.enabled = true;
    cache_config.min_query_cost_ms = 0.0;
    cache_ = std::make_unique<cache::CacheManager>(
        cache_config, cache::NgramConfigMap{
                          {kTable, {settings.ngram_size, settings.kanji_ngram_size, settings.cross_boundary_ngrams}}});
  }

  void Apply(const Change& change) {
    model_.Apply(change);
    ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(change.ToEvent(), *table_.index, *table_.doc_store, table_.config,
                                                   config_.mysql, nullptr, cache_.get(), &table_.bm25_stats));
    ExpectEqualToModel();
  }

  /// What the server does to the table on its own while it replicates.
  void Maintain() {
    table_.index->Optimize(table_.doc_store->Size());
    table_.doc_store->Compact();
    ExpectEqualToModel();
  }

  [[nodiscard]] const Model& model() const { return model_; }
  [[nodiscard]] size_t cache_hits() const { return cache_hits_; }
  [[nodiscard]] size_t documents_found() const { return documents_found_; }

 private:
  void ExpectEqualToModel() {
    ExpectEqualDocuments();
    ExpectEqualPostings();
    for (const Search& search : searches_) {
      SCOPED_TRACE(search.Describe());
      ExpectEqualSearch(search);
    }
  }

  void ExpectEqualDocuments() {
    uint64_t counted = 0;
    uint64_t length = 0;
    std::map<std::optional<std::string>, std::vector<DocId>> by_category;
    for (int number = 1; number <= kKeyCount; ++number) {
      const std::string key = std::to_string(number);
      SCOPED_TRACE("row " + key);
      const auto row = model_.rows().find(key);
      const auto doc_id = table_.doc_store->GetDocId(key);
      ASSERT_EQ(doc_id.has_value(), row != model_.rows().end());
      if (!doc_id.has_value()) {
        continue;
      }
      const Text& text = row->second.text;
      counted += text.empty() ? 0 : 1;
      length += text.size();
      by_category[row->second.filters.category].push_back(*doc_id);
      const auto document = table_.doc_store->GetDocument(*doc_id);
      ASSERT_TRUE(document.has_value());
      EXPECT_EQ(document->primary_key, key);
      EXPECT_TRUE(document->filters == row->second.filters.ToMap());
      EXPECT_EQ(std::signbit(std::get<double>(document->filters.at("score"))), std::signbit(row->second.filters.score));
      if (settings_.store_texts) {
        EXPECT_EQ(table_.doc_store->GetNormalizedText(*doc_id).value_or(""), Normalized(text));
        EXPECT_EQ(table_.doc_store->GetOriginalText(*doc_id).value_or(""), Raw(text));
      }
    }
    EXPECT_EQ(table_.doc_store->Size(), model_.rows().size());
    if (settings_.store_texts) {
      EXPECT_EQ(table_.bm25_stats.doc_count.load(), counted);
      EXPECT_EQ(table_.bm25_stats.total_doc_length.load(), length);
    }
    for (const char* category : {"news", "sport", ""}) {
      std::vector<DocId> expected = by_category[category];
      std::sort(expected.begin(), expected.end());
      EXPECT_EQ(Sorted(table_.doc_store->FilterByValue("category", std::string(category))), expected) << category;
    }
  }

  void ExpectEqualPostings() {
    std::map<std::string, std::vector<std::string>> expected;
    size_t posting_count = 0;
    for (const auto& [key, row] : model_.rows()) {
      for (const std::string& ngram : Ngrams(row.text, settings_)) {
        expected[ngram].push_back(key);
        ++posting_count;
      }
    }
    for (const auto& [ngram, keys] : expected) {
      EXPECT_EQ(Keys(table_.index->SearchOr({ngram})), keys) << "n-gram '" << ngram << "'";
    }
    const auto statistics = table_.index->GetStatistics();
    EXPECT_EQ(statistics.total_terms, expected.size());
    EXPECT_EQ(statistics.total_postings, posting_count);
  }

  void ExpectEqualSearch(const Search& search) {
    auto params = server::search_pipeline::BuildPipelineParamsFromContext(table_, &config_, cache_.get(), 1000,
                                                                          /*attach_bm25_stats=*/true);
    // Read before the search, which rejects some stale entries by looking for deleted documents.
    const auto cached = cache_->Lookup(server::search_pipeline::BuildCanonicalCacheQuery(search.query, params));
    const auto found = server::search_pipeline::ExecuteFullPipeline(search.query, params);
    params.cache_manager = nullptr;
    const auto uncached = server::search_pipeline::ExecuteFullPipeline(search.query, params);
    ASSERT_EQ(found.has_value(), uncached.has_value());
    if (!found.has_value()) {
      ASSERT_FALSE(settings_.store_texts) << found.error().message();
      return;
    }
    if (cached.has_value()) {
      ++cache_hits_;
      EXPECT_EQ(Sorted(*cached), Sorted(uncached->results)) << "a stale result is still cached";
    }
    documents_found_ += found->results.size();
    EXPECT_EQ(Sorted(found->results), Sorted(uncached->results));
    if (search.modelled && settings_.store_texts) {
      std::vector<std::string> expected;
      for (const auto& [key, row] : model_.rows()) {
        if (search.Finds(row)) {
          expected.push_back(key);
        }
      }
      EXPECT_EQ(Keys(uncached->results), expected);
    }
  }

  static std::vector<DocId> Sorted(std::vector<DocId> doc_ids) {
    std::sort(doc_ids.begin(), doc_ids.end());
    return doc_ids;
  }

  [[nodiscard]] std::vector<std::string> Keys(const std::vector<DocId>& doc_ids) const {
    std::vector<std::string> keys;
    for (const DocId doc_id : doc_ids) {
      keys.push_back(table_.doc_store->GetPrimaryKey(doc_id).value_or("no such document"));
    }
    std::sort(keys.begin(), keys.end());
    return keys;
  }

  TableSettings settings_;
  Model model_;
  std::vector<Search> searches_;
  config::Config config_;
  server::TableContext table_;
  std::unique_ptr<cache::CacheManager> cache_;
  size_t cache_hits_ = 0;
  size_t documents_found_ = 0;
};

class Generator {
 public:
  explicit Generator(uint32_t seed) : rng_(seed) {}

  size_t Below(size_t bound) { return rng_() % bound; }
  bool OneIn(size_t count) { return Below(count) == 0; }

  std::string Key() { return std::to_string(1 + Below(kKeyCount)); }

  Text RandomText(size_t shortest, size_t longest) {
    Text text(shortest + Below(longest - shortest + 1));
    for (size_t& character : text) {
      character = Below(Characters().size());
    }
    return text;
  }

  Filters RandomFilters() {
    static const std::vector<std::optional<std::string>> kCategories = {"news", "sport", "", std::nullopt};
    static const std::vector<double> kScores = {0.0, -0.0, 1.5};
    Filters filters;
    filters.status = OneIn(4) ? 0 : 1;
    filters.category = kCategories[Below(kCategories.size())];
    filters.rank = static_cast<int64_t>(Below(3));
    filters.score = kScores[Below(kScores.size())];
    return filters;
  }

  /// An UPDATE of a row the way applications write them: any of text, filters and key, or nothing at all.
  Change Update(const std::string& key, const Row& row, const std::string& free_key) {
    Change change{BinlogEventType::UPDATE, key, {}, row.text, row.filters};
    if (!OneIn(3)) {
      change.text = RandomText(0, kMaxTextLength);
    }
    if (OneIn(2)) {
      change.filters = RandomFilters();
    } else if (OneIn(4)) {
      change.filters.score = -change.filters.score;
    }
    if (OneIn(4)) {
      change.old_key = key;
      change.key = free_key;
    }
    return change;
  }

  /// Any change at all, whether or not the rows it names exist.
  Change AnyChange(const Rows& rows, bool may_omit_text) {
    const std::string key = Key();
    const size_t kind = Below(100);
    if (kind == 0) {
      return {BinlogEventType::DDL, key, {}, Text{}, {}};
    }
    if (kind < 25) {
      return {BinlogEventType::INSERT, key, {}, RandomText(0, kMaxTextLength), RandomFilters()};
    }
    if (kind < 40) {
      return {BinlogEventType::DELETE, key, {}, RandomText(0, kMaxTextLength), RandomFilters()};
    }
    const auto row = rows.find(key);
    Change change =
        Update(key, row != rows.end() ? row->second : Row{RandomText(0, kMaxTextLength), RandomFilters()}, Key());
    if (may_omit_text && OneIn(6)) {
      change.text.reset();
    }
    return change;
  }

  /// A change the source could really have written to @p rows.
  Change PossibleChange(const Rows& rows) {
    if (OneIn(150)) {
      return {BinlogEventType::DDL, "1", {}, Text{}, {}};
    }
    const std::string key = Key();
    const auto row = rows.find(key);
    if (row == rows.end()) {
      return {BinlogEventType::INSERT, key, {}, RandomText(0, kMaxTextLength), RandomFilters()};
    }
    if (OneIn(4)) {
      return {BinlogEventType::DELETE, key, {}, row->second.text, row->second.filters};
    }
    std::string free_key = Key();
    if (rows.count(free_key) != 0) {
      free_key = key;
    }
    return Update(key, row->second, free_key);
  }

  std::vector<Search> Searches() {
    constexpr size_t kCount = 6;
    std::vector<Search> searches;
    for (size_t number = 0; number < kCount; ++number) {
      Search search;
      search.query.type = query::QueryType::SEARCH;
      search.query.table = kTable;
      search.terms.push_back(RandomText(1, kMaxTermLength));
      search.query.search_text = Raw(search.terms.back());
      if (OneIn(3)) {
        search.terms.push_back(RandomText(1, kMaxTermLength));
        search.query.and_terms.push_back(Raw(search.terms.back()));
      }
      if (OneIn(3)) {
        search.excluded.push_back(RandomText(1, kMaxTermLength));
        search.query.not_terms.push_back(Raw(search.excluded.back()));
      }
      if (OneIn(4)) {
        search.query.filters.push_back({"category", query::FilterOp::EQ, OneIn(2) ? "news" : "sport"});
      }
      if (OneIn(4)) {
        search.query.filters.push_back({"rank", query::FilterOp::GTE, "1"});
      }
      if (OneIn(3)) {
        search.query.filters.push_back({"score", query::FilterOp::EQ, "0"});
        search.modelled = false;
      }
      if (OneIn(6)) {
        search.query.fuzzy_max_distance = 1;
        search.modelled = false;
      } else if (OneIn(6)) {
        search.query.search_text += " OR " + Raw(RandomText(1, kMaxTermLength));
        search.modelled = false;
      }
      searches.push_back(std::move(search));
    }
    return searches;
  }

 private:
  std::mt19937 rng_;
};

uint32_t SeedCount() {
  const char* requested = std::getenv("MYGRAMDB_APPLY_RANDOM_SEEDS");
  return requested == nullptr ? 1 : static_cast<uint32_t>(std::strtoul(requested, nullptr, 10));
}

template <typename Run>
void ForEverySettingAndSeed(Run run) {
  // Empty texts and refused operations log a warning each, thousands in a run.
  spdlog::set_level(spdlog::level::off);
  size_t cache_hits = 0;
  size_t documents_found = 0;
  size_t changes = 0;
  const std::vector<TableSettings> all = AllSettings();
  for (uint32_t round = 0; round < SeedCount(); ++round) {
    for (size_t number = 0; number < all.size(); ++number) {
      const auto seed = static_cast<uint32_t>(round * all.size() + number);
      Generator generator(seed);
      TableSettings settings = all[number];
      settings.required_filter = generator.OneIn(2);
      SCOPED_TRACE("seed " + std::to_string(seed) + ": " + settings.Describe());
      Replica replica(settings, generator.Searches());
      changes += run(generator, replica, settings);
      if (::testing::Test::HasFailure()) {
        return;
      }
      cache_hits += replica.cache_hits();
      documents_found += replica.documents_found();
    }
  }
  EXPECT_GT(cache_hits, changes / 2) << "too few searches came from the cache to test its invalidation";
  EXPECT_GT(documents_found, changes) << "too few searches found anything";
  ::testing::Test::RecordProperty("changes", static_cast<int>(changes));
  ::testing::Test::RecordProperty("cache_hits", static_cast<int>(cache_hits));
}

/// Any event in any order: repeats, rows that exist or not, keys already taken.
TEST(BinlogApplyRandomTest, AnyEventsLeaveTheTableEqualToTheModel) {
  constexpr size_t kChanges = 40;
  ForEverySettingAndSeed([](Generator& generator, Replica& replica, const TableSettings& settings) {
    std::vector<Change> applied;
    for (size_t step = 0; step < kChanges; ++step) {
      const bool repeats = !applied.empty() && generator.OneIn(5);
      applied.push_back(repeats ? applied[applied.size() - 1 - generator.Below(std::min<size_t>(applied.size(), 5))]
                                : generator.AnyChange(replica.model().rows(), settings.store_texts));
      SCOPED_TRACE("step " + std::to_string(step) + ": " + applied.back().Describe());
      replica.Apply(applied.back());
      if (generator.OneIn(20)) {
        replica.Maintain();
      }
      if (::testing::Test::HasFailure()) {
        break;
      }
    }
    return applied.size();
  });
}

/// A history resumed from an earlier position any number of times ends at the source's rows.
TEST(BinlogApplyRandomTest, AReplayedHistoryEndsAtTheRowsOfTheSource) {
  constexpr size_t kHistoryLength = 30;
  constexpr size_t kLongestRewind = 15;
  constexpr size_t kRewinds = 3;
  ForEverySettingAndSeed([](Generator& generator, Replica& replica, const TableSettings& settings) {
    Model source(/*required_filter=*/false);
    std::vector<Change> history;
    while (history.size() < kHistoryLength) {
      history.push_back(generator.PossibleChange(source.rows()));
      source.Apply(history.back());
    }
    size_t changes = 0;
    size_t rewinds_left = kRewinds;
    for (size_t position = 0; position < history.size();) {
      SCOPED_TRACE("position " + std::to_string(position) + ": " + history[position].Describe());
      replica.Apply(history[position]);
      ++changes;
      ++position;
      if (::testing::Test::HasFailure()) {
        return changes;
      }
      if (rewinds_left > 0 && (position == history.size() || generator.OneIn(15))) {
        --rewinds_left;
        position -= std::min(position, generator.Below(kLongestRewind));
      }
    }
    Rows expected = source.rows();
    for (auto row = expected.begin(); row != expected.end();) {
      const bool kept = !settings.required_filter || row->second.filters.status == 1;
      row = kept ? std::next(row) : expected.erase(row);
    }
    EXPECT_TRUE(replica.model().rows() == expected) << "the replay ended elsewhere than the source";
    return changes;
  });
}

}  // namespace
}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
