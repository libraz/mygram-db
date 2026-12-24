/**
 * @file random_table.h
 * @brief A table that changes at random, the rows it should hold, and the order replies should have
 *
 * Commands run through the real parser and handlers with the cache on.
 */

#pragma once

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"
#include "support/handler_context.h"
#include "support/random_query.h"

namespace mygramdb::testing {

inline constexpr const char* kTableKey = "db.t";

/// @p value as one of the integer types a column can hold; an unsigned type only when the value fits.
inline storage::FilterValue StoredInteger(int64_t value, size_t type) {
  switch (type) {
    case 1:
      return static_cast<int16_t>(value);
    case 2:
      return static_cast<int32_t>(value);
    case 3:
      return value < 0 ? storage::FilterValue(value) : storage::FilterValue(static_cast<uint16_t>(value));
    case 4:
      return value < 0 ? storage::FilterValue(value) : storage::FilterValue(static_cast<uint64_t>(value));
    default:
      return value;
  }
}

struct Row {
  storage::DocId doc_id = 0;
  std::string text;
  std::optional<int64_t> number;
  size_t number_type = 0;  ///< which stored type holds number, see StoredInteger
  std::optional<std::string> label;
  std::optional<double> ratio;
  std::optional<int64_t> seconds;

  [[nodiscard]] storage::FilterMap Filters() const {
    storage::FilterMap filters;
    filters["number"] = number ? StoredInteger(*number, number_type) : storage::FilterValue(std::monostate{});
    filters["label"] = label ? storage::FilterValue(*label) : storage::FilterValue(std::monostate{});
    filters["ratio"] = ratio ? storage::FilterValue(*ratio) : storage::FilterValue(std::monostate{});
    filters["time"] =
        seconds ? storage::FilterValue(storage::TimeValue{*seconds}) : storage::FilterValue(std::monostate{});
    return filters;
  }
};

using Rows = std::map<std::string, Row>;

/// Negative integers by value, then the rest by bytes with non-negative integers zero-padded to 20 digits.
inline std::tuple<bool, int64_t, std::string> PrimaryKeyOrder(const std::string& key) {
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
  explicit Table(RandomSource& random, const std::string& verify_text = "all")
      : random_(random),
        key_style_(static_cast<KeyStyle>(random.Below(3))),
        mixes_integer_types_(random.OneIn(2)),
        context_(MakeContext(random)) {
    config_.memory.verify_text = verify_text;
    config_.cache.enabled = true;
    config_.cache.min_query_cost_ms = 0.0;
    config_.tables.push_back(context_->config);
    const auto& settings = context_->config;
    cache::NgramConfigMap ngrams;
    ngrams[kTableKey] =
        cache::NgramConfig{settings.ngram_size, settings.kanji_ngram_size, settings.cross_boundary_ngrams};
    cache_ = std::make_unique<cache::CacheManager>(config_.cache, std::move(ngrams));
    catalog_ = std::make_unique<server::TableCatalog>(
        std::unordered_map<std::string, server::TableContext*>{{kTableKey, context_.get()}});
    handler_context_ = std::make_unique<server::HandlerContext>(
        MakeHandlerContext(stats_, &config_, "/tmp", loading_, saving_, optimizing_, replication_paused_));
    handler_context_->table_catalog = catalog_.get();
    handler_context_->cache_manager = cache_.get();
  }

  [[nodiscard]] const Rows& rows() const { return rows_; }
  [[nodiscard]] const config::TableConfig& settings() const { return context_->config; }
  [[nodiscard]] index::Index& index() { return *context_->index; }
  [[nodiscard]] uint64_t cache_hits() const { return cache_->GetStatistics().cache_hits; }

  /// Loads synonym groups the way a server does, from a file.
  void LoadSynonyms(const std::vector<std::vector<std::string>>& groups) {
    const std::string path = ::testing::TempDir() + "random_table_synonyms_" + std::to_string(::getpid()) + ".tsv";
    std::ofstream file(path);
    for (const auto& group : groups) {
      for (size_t i = 0; i < group.size(); ++i) {
        file << (i == 0 ? "" : "\t") << group[i];
      }
      file << "\n";
    }
    file.close();
    context_->synonym_dict = std::make_unique<query::SynonymDictionary>();
    const auto loaded = context_->synonym_dict->LoadFromFile(
        path, [this](std::string_view term) { return context_->index->NormalizeText(term); });
    std::remove(path.c_str());
    ASSERT_TRUE(loaded.has_value()) << loaded.error().message();
  }

  /// Adds, updates or removes a row about every other time.
  void ChangeAtRandom() {
    switch (random_.Below(6)) {
      case 0:
        return Add();
      case 1:
        return Update();
      case 2:
        return Remove();
      default:
        return;
    }
  }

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
    server::ConnectionContext connection;
    return Handler(*handler_context_).Handle(*query, connection);
  }

 private:
  static std::unique_ptr<server::TableContext> MakeContext(RandomSource& random) {
    auto context = std::make_unique<server::TableContext>();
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
    row.text = context_->index->NormalizeText(RandomText(random_));
    if (!random_.OneIn(4)) {
      // Values whose order differs between their numbers and their little-endian bytes.
      row.number = random_.Of<int64_t>({-300, -1, 0, 1, 2, 256, 300});
      row.number_type = mixes_integer_types_ ? random_.Below(5) : 0;
    }
    if (!random_.OneIn(4)) {
      row.label = random_.Of<std::string>({"x", "y", "X", "xy", "猫", "10", "9"});
    }
    if (!random_.OneIn(4)) {
      row.ratio = random_.Between(-4, 4) * 0.5;
    }
    if (!random_.OneIn(4)) {
      row.seconds = random_.Of<int64_t>({-3600, -1, 0, 1, 256, 3600});
    }
    return row;
  }

  Rows::iterator AnyRow() { return std::next(rows_.begin(), static_cast<std::ptrdiff_t>(random_.Below(rows_.size()))); }

  RandomSource& random_;
  KeyStyle key_style_;
  bool mixes_integer_types_;
  std::unique_ptr<server::TableContext> context_;
  config::Config config_;
  std::unique_ptr<cache::CacheManager> cache_;
  std::unique_ptr<server::TableCatalog> catalog_;
  server::ServerStats stats_;
  std::atomic<bool> loading_{false};
  std::atomic<bool> saving_{false};
  std::atomic<bool> optimizing_{false};
  std::atomic<bool> replication_paused_{false};
  std::unique_ptr<server::HandlerContext> handler_context_;
  Rows rows_;
  int last_key_ = 0;
};

struct Page {
  size_t offset = 0;
  size_t limit = 1000;

  [[nodiscard]] std::string Clause() const {
    return " LIMIT " + std::to_string(limit) + (offset == 0 ? "" : " OFFSET " + std::to_string(offset));
  }
};

inline Page RandomPage(RandomSource& random) {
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
inline const std::vector<Sort>& Sorts() {
  static constexpr auto kByPrimaryKey = [](const auto& lhs, const auto& rhs) {
    return Compare(PrimaryKeyOrder(lhs.first), PrimaryKeyOrder(rhs.first));
  };
  static const std::vector<Sort> kSorts = {
      {"", kByPrimaryKey},
      {"id", kByPrimaryKey},
      {"number", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.number, rhs.second.number); }},
      {"label", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.label, rhs.second.label); }},
      {"ratio", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.ratio, rhs.second.ratio); }},
      {"time", [](const auto& lhs, const auto& rhs) { return Compare(lhs.second.seconds, rhs.second.seconds); }},
  };
  return kSorts;
}

inline void SortRows(std::vector<std::pair<std::string, Row>>& rows, const Sort& sort, bool ascending) {
  std::sort(rows.begin(), rows.end(), [&](const auto& lhs, const auto& rhs) {
    int order = sort.compare(lhs, rhs);
    if (order == 0) {
      order = Compare(lhs.second.doc_id, rhs.second.doc_id);
    }
    return ascending ? order < 0 : order > 0;
  });
}

using NamedRows = std::vector<std::pair<std::string, Row>>;
using ValueCounts = std::vector<std::pair<std::string, uint64_t>>;

inline std::string DisplayValue(const std::string& value) {
  return value;
}
inline std::string DisplayValue(int64_t value) {
  return std::to_string(value);
}

/// The values @p Column has in @p rows, by descending count and then by ascending value.
template <auto Column>
ValueCounts CountValues(const NamedRows& rows) {
  std::map<std::decay_t<decltype(*(Row{}.*Column))>, uint64_t> counts;
  for (const auto& [key, row] : rows) {
    if ((row.*Column).has_value()) {
      ++counts[*(row.*Column)];
    }
  }
  ValueCounts ranked;
  for (const auto& [value, count] : counts) {
    ranked.emplace_back(DisplayValue(value), count);
  }
  std::stable_sort(ranked.begin(), ranked.end(),
                   [](const auto& lhs, const auto& rhs) { return lhs.second > rhs.second; });
  return ranked;
}

struct Facet {
  const char* column;
  ValueCounts (*count)(const NamedRows&);
};

inline const std::vector<Facet>& Facets() {
  static const std::vector<Facet> kFacets = {
      {"number", CountValues<&Row::number>},
      {"label", CountValues<&Row::label>},
      {"time", CountValues<&Row::seconds>},
  };
  return kFacets;
}

/// The reply to a FACET that counts @p values.
inline std::string FacetReply(const ValueCounts& values, const Page& page = {}) {
  const size_t first = std::min(page.offset, values.size());
  const size_t last = std::min(values.size(), page.offset + page.limit);
  std::string reply = "OK FACET " + std::to_string(last - first) + " " + std::to_string(values.size()) + "\r\n";
  for (size_t i = first; i < last; ++i) {
    reply += values[i].first + "\t" + std::to_string(values[i].second) + "\r\n";
  }
  return reply + "\r\n";
}

}  // namespace mygramdb::testing
