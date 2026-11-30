/**
 * @file list_query_benchmark_test.cpp
 * @brief Cost of text-less COUNT and SEARCH over a two-million-row table.
 *
 * The corpus has one row per primary key 1..N, inserted in key order except
 * for a held-back fraction inserted last, which become primary-key order
 * exceptions. Three shapes are gated at 50 ms (minimum of five runs) for COUNT
 * and for a 60-row SEARCH page at the first, middle and last offset: no
 * condition, a 99% range on a unique column, and a low-cardinality range
 * combined with IS NULL on another column. Each SEARCH timing is split into the
 * pipeline (set operations) and the page extraction.
 *
 * Reported without a gate: the last page with no exceptions (as right after a
 * full load), a 10% exception rate, a range cut at the middle of a
 * unique column, both filter paths on either side of kRangeBitmapMinCandidates,
 * and a selective equality followed by a range through the bitmap entry point
 * against the same range evaluated per document.
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {
namespace {

using mygram::utils::MakeRoaringFromVector;
using mygram::utils::RoaringBitmapPtr;

constexpr uint32_t kRows = 2000000;
constexpr int64_t kCreatedAtBase = 1600000000;
/// Coprime with kRows, so (i * kPermutationStep) % kRows permutes the rows.
constexpr uint64_t kPermutationStep = 1000003;
constexpr uint32_t kPageSize = 60;
constexpr int kRuns = 5;
constexpr double kGateMs = 50.0;
constexpr size_t kBatchRows = 65536;
constexpr int kNgramSize = 2;
/// Held-back rates: every Nth row is inserted out of primary-key order.
constexpr uint32_t kOneInAThousand = 1000;
constexpr uint32_t kOneInTen = 10;
/// Every row in primary-key order: the state right after a full load.
constexpr uint32_t kNoExceptions = 0;

/// splitmix64 finalizer constants.
constexpr uint64_t kMixIncrement = 0x9e3779b97f4a7c15ULL;
constexpr uint64_t kMixMultiplierA = 0xbf58476d1ce4e5b9ULL;
constexpr uint64_t kMixMultiplierB = 0x94d049bb133111ebULL;
/// Per-column salts so the derived columns are independent of each other.
constexpr uint32_t kCidSalt = 0x5bd1e995U;
constexpr uint32_t kAuthorSalt = 0x27d4eb2fU;
constexpr uint32_t kTeamSalt = 0x165667b1U;
/// is_public: 1 in kPrivateEvery rows is 0, the rest spread over 1..kPublicLevels.
constexpr uint64_t kPrivateEvery = 10;
constexpr uint64_t kPublicLevels = 3;
constexpr uint64_t kCidPercent = 23;
constexpr uint64_t kAuthors = 10000;
constexpr uint64_t kTeams = 500;
// Report column widths.
constexpr int kLabelColumn = 37;
constexpr int kCommandColumn = 20;
constexpr int kMinColumn = 9;
constexpr int kEqualityColumn = 18;
constexpr int kRangeColumn = 22;
constexpr int kCandidatesColumn = 11;
constexpr int kBitmapMsColumn = 21;
constexpr int kMsColumn = 16;

uint64_t Mix(uint64_t value) {
  value += kMixIncrement;
  value = (value ^ (value >> 30U)) * kMixMultiplierA;
  value = (value ^ (value >> 27U)) * kMixMultiplierB;
  return value ^ (value >> 31U);
}

int64_t CreatedAt(uint32_t row) {
  return kCreatedAtBase + static_cast<int64_t>((row * kPermutationStep) % kRows);
}
int8_t IsPublic(uint32_t row) {
  const uint64_t mixed = Mix(row);
  return mixed % kPrivateEvery == 0 ? int8_t{0} : static_cast<int8_t>(1 + (mixed / kPrivateEvery) % kPublicLevels);
}
bool HasCid(uint32_t row) {
  return Mix(row ^ kCidSalt) % 100 < kCidPercent;
}
int32_t AuthorId(uint32_t row) {
  return static_cast<int32_t>(Mix(row ^ kAuthorSalt) % kAuthors);
}
int32_t TeamId(uint32_t row) {
  return static_cast<int32_t>(Mix(row ^ kTeamSalt) % kTeams);
}

double ElapsedMs(std::chrono::steady_clock::time_point start, std::chrono::steady_clock::time_point end) {
  return std::chrono::duration<double, std::milli>(end - start).count();
}

std::string Join(const std::vector<double>& values) {
  std::ostringstream out;
  out << std::fixed << std::setprecision(2);
  for (size_t i = 0; i < values.size(); ++i) {
    out << (i == 0 ? "" : " ") << values[i];
  }
  return out.str();
}

double Min(const std::vector<double>& values) {
  return *std::min_element(values.begin(), values.end());
}

double Median(std::vector<double> values) {
  std::sort(values.begin(), values.end());
  return values[values.size() / 2];
}

using mygram::utils::RoaringToVector;

query::FilterCondition Condition(std::string column, query::FilterOp op, std::string value = {}) {
  query::FilterCondition condition;
  condition.column = std::move(column);
  condition.op = op;
  condition.value = std::move(value);
  return condition;
}

class ListQueryBenchmarkTest : public ::testing::Test {
 protected:
  /// Build the corpus; rows with row % held_back_every == 0 are inserted last (none for kNoExceptions).
  /// Row kRows - 1 is never held back, so every held-back key is below the largest in-order key and
  /// counts as an exception.
  void BuildCorpus(uint32_t held_back_every) {
    index_ = std::make_unique<index::Index>(kNgramSize);
    doc_store_ = std::make_unique<storage::DocumentStore>();
    doc_store_->SetStoreTexts(false);

    std::vector<uint32_t> order;
    order.reserve(kRows);
    std::vector<uint32_t> held_back;
    for (uint32_t row = 0; row < kRows; ++row) {
      (held_back_every != kNoExceptions && row % held_back_every == 0 ? held_back : order).push_back(row);
    }
    order.insert(order.end(), held_back.begin(), held_back.end());
    held_back_count_ = held_back.size();

    const auto build_start = std::chrono::steady_clock::now();
    std::vector<storage::DocumentStore::DocumentItem> batch;
    batch.reserve(kBatchRows);
    const auto flush = [&] {
      const auto added = doc_store_->AddDocumentBatch(batch);
      ASSERT_TRUE(added.has_value()) << added.error().message();
      batch.clear();
    };
    for (const uint32_t row : order) {
      storage::FilterMap filters;
      filters.emplace("created_at", CreatedAt(row));
      filters.emplace("is_public", IsPublic(row));
      filters.emplace("dmm_cid", HasCid(row) ? storage::FilterValue{"cid" + std::to_string(row)}
                                             : storage::FilterValue{std::monostate{}});
      filters.emplace("author_id", AuthorId(row));
      filters.emplace("team_id", TeamId(row));
      batch.push_back({std::to_string(row + 1), std::move(filters), "", ""});
      if (batch.size() == kBatchRows) {
        flush();
      }
    }
    if (!batch.empty()) {
      flush();
    }
    std::cout << "\nCorpus: " << kRows << " rows, " << held_back_count_ << " held back, built in " << std::fixed
              << std::setprecision(0) << ElapsedMs(build_start, std::chrono::steady_clock::now()) << " ms" << std::endl;
    ASSERT_EQ(doc_store_->Size(), kRows);
    ASSERT_EQ(doc_store_->PrimaryKeyOrderExceptionCount(), held_back_count_);
  }

  FullPipelineParams MakeParams() {
    FullPipelineParams params;
    params.current_index = index_.get();
    params.current_doc_store = doc_store_.get();
    params.full_config = &config_;
    params.ngram_size = kNgramSize;
    params.primary_key_column = "id";
    return params;
  }

  RelevanceSortParams MakeSortParams() {
    RelevanceSortParams params;
    params.index = index_.get();
    params.doc_store = doc_store_.get();
    params.full_config = &config_;
    params.ngram_size = kNgramSize;
    return params;
  }

  static query::Query MakeQuery(query::QueryType type, std::vector<query::FilterCondition> filters,
                                uint32_t offset = 0) {
    query::Query query;
    query.type = type;
    query.table = "threads";
    query.filters = std::move(filters);
    query.limit = kPageSize;
    query.limit_explicit = true;
    query.offset = offset;
    query.offset_explicit = offset != 0;
    return query;
  }

  /// Minimum COUNT time of kRuns; checks the count each time.
  double MeasureCount(const std::string& label, const std::vector<query::FilterCondition>& filters, uint64_t expected) {
    const query::Query query = MakeQuery(query::QueryType::COUNT, filters);
    std::vector<double> runs;
    for (int run = 0; run < kRuns; ++run) {
      const auto start = std::chrono::steady_clock::now();
      auto output = ExecuteFullPipeline(query, MakeParams());
      const auto end = std::chrono::steady_clock::now();
      EXPECT_TRUE(output.has_value());
      if (output) {
        EXPECT_EQ(output->total_matched, expected) << label;
      }
      runs.push_back(ElapsedMs(start, end));
    }
    std::cout << "  " << std::left << std::setw(kLabelColumn) << label << std::setw(kCommandColumn) << "COUNT"
              << std::right << std::fixed << std::setprecision(2) << std::setw(kMinColumn) << Min(runs) << "   ["
              << Join(runs) << "]" << std::endl;
    return Min(runs);
  }

  /// Minimum SEARCH time (pipeline + page) of kRuns, with the split of the fastest run.
  double MeasureSearch(const std::string& label, const std::vector<query::FilterCondition>& filters, uint64_t expected,
                       const char* offset_name, uint32_t offset) {
    const query::Query query = MakeQuery(query::QueryType::SEARCH, filters, offset);
    std::vector<double> totals;
    std::vector<double> pipelines;
    std::vector<double> pages;
    for (int run = 0; run < kRuns; ++run) {
      const auto start = std::chrono::steady_clock::now();
      auto output = ExecuteFullPipeline(query, MakeParams());
      const auto middle = std::chrono::steady_clock::now();
      EXPECT_TRUE(output.has_value());
      if (!output) {
        return 0.0;
      }
      auto page = SortAndPaginateResults(query, *output, MakeSortParams(), "id");
      const auto end = std::chrono::steady_clock::now();
      EXPECT_TRUE(page.has_value());
      EXPECT_EQ(output->total_matched, expected) << label;
      if (page) {
        CheckPage(*page, expected, offset);
      }
      totals.push_back(ElapsedMs(start, end));
      pipelines.push_back(ElapsedMs(start, middle));
      pages.push_back(ElapsedMs(middle, end));
    }
    const size_t fastest = static_cast<size_t>(std::min_element(totals.begin(), totals.end()) - totals.begin());
    std::cout << "  " << std::left << std::setw(kLabelColumn) << label << std::setw(kCommandColumn)
              << (std::string("SEARCH ") + offset_name) << std::right << std::fixed << std::setprecision(2)
              << std::setw(kMinColumn) << totals[fastest] << "   [" << Join(totals) << "]  median " << Median(totals)
              << "  sets " << pipelines[fastest] << " + page " << pages[fastest] << std::endl;
    return totals[fastest];
  }

  /// A full page except at the end, in strictly descending primary-key order.
  void CheckPage(const std::vector<storage::DocId>& page, uint64_t matched, uint32_t offset) const {
    const uint64_t remaining = matched > offset ? matched - offset : 0;
    EXPECT_EQ(page.size(), std::min<uint64_t>(remaining, kPageSize));
    uint64_t previous = UINT64_MAX;
    for (const storage::DocId doc_id : page) {
      const auto primary_key = doc_store_->GetPrimaryKey(doc_id);
      ASSERT_TRUE(primary_key.has_value());
      const uint64_t key = std::stoull(*primary_key);
      EXPECT_LT(key, previous);
      previous = key;
    }
  }

  /// COUNT and SEARCH at the first, middle and last page of one shape; returns the slowest minimum.
  double MeasureShape(const std::string& label, const std::vector<query::FilterCondition>& filters, uint64_t expected) {
    const auto middle = static_cast<uint32_t>(expected / 2);
    const auto last = static_cast<uint32_t>(expected > kPageSize ? expected - kPageSize : 0);
    double slowest = MeasureCount(label, filters, expected);
    slowest = std::max(slowest, MeasureSearch(label, filters, expected, "OFFSET 0", 0));
    slowest = std::max(slowest, MeasureSearch(label, filters, expected, "OFFSET mid", middle));
    slowest = std::max(slowest, MeasureSearch(label, filters, expected, "OFFSET last", last));
    return slowest;
  }

  RoaringBitmapPtr LiveDocs() const {
    auto live = doc_store_->SnapshotLiveDocs();
    EXPECT_TRUE(live.has_value());
    return live ? std::move(*live) : RoaringBitmapPtr{};
  }

  static void PrintHeader() {
    std::cout << "  " << std::left << std::setw(kLabelColumn) << "shape" << std::setw(kCommandColumn) << "command"
              << std::right << std::setw(kMinColumn) << "min ms" << "   [all runs]" << std::endl;
  }

  config::Config config_;
  std::unique_ptr<index::Index> index_;
  std::unique_ptr<storage::DocumentStore> doc_store_;
  size_t held_back_count_ = 0;
};

const std::string kBoundary99 = std::to_string(kCreatedAtBase + static_cast<int64_t>(kRows) / 100 * 99);
const std::string kBoundaryMiddle = std::to_string(kCreatedAtBase + static_cast<int64_t>(kRows) / 2);

uint64_t CountShapeC() {
  uint64_t count = 0;
  for (uint32_t row = 0; row < kRows; ++row) {
    count += (IsPublic(row) >= 1 && !HasCid(row)) ? 1 : 0;
  }
  return count;
}

/**
 * @brief The three request shapes stay under 50 ms at 0.1% exceptions.
 */
TEST_F(ListQueryBenchmarkTest, GatedShapesAtOneInAThousandExceptions) {
  BuildCorpus(kOneInAThousand);
  PrintHeader();
  const double all_rows = MeasureShape("(a) no condition", {}, kRows);
  const double unique_range =
      MeasureShape("(b) created_at < 99%", {Condition("created_at", query::FilterOp::LT, kBoundary99)},
                   static_cast<uint64_t>(kRows) / 100 * 99);
  const double two_conditions =
      MeasureShape("(c) is_public >= 1, dmm_cid IS NULL",
                   {Condition("is_public", query::FilterOp::GTE, "1"), Condition("dmm_cid", query::FilterOp::IS_NULL)},
                   CountShapeC());
  EXPECT_LE(all_rows, kGateMs);
  EXPECT_LE(unique_range, kGateMs);
  EXPECT_LE(two_conditions, kGateMs);
}

/**
 * @brief Reported only: the last page with no exceptions, as right after a full load.
 */
TEST_F(ListQueryBenchmarkTest, ReportsDeepOffsetWithoutExceptions) {
  BuildCorpus(kNoExceptions);
  PrintHeader();
  MeasureSearch("(a) no condition", {}, kRows, "OFFSET last", kRows - kPageSize);
  const uint64_t shape_c = CountShapeC();
  MeasureSearch("(c) is_public >= 1, dmm_cid IS NULL",
                {Condition("is_public", query::FilterOp::GTE, "1"), Condition("dmm_cid", query::FilterOp::IS_NULL)},
                shape_c, "OFFSET last", static_cast<uint32_t>(shape_c - kPageSize));
}

/**
 * @brief Reported only: the same shapes when one row in ten is an exception.
 */
TEST_F(ListQueryBenchmarkTest, ReportsOneInTenExceptions) {
  BuildCorpus(kOneInTen);
  PrintHeader();
  MeasureShape("(a) no condition", {}, kRows);
  MeasureShape("(c) is_public >= 1, dmm_cid IS NULL",
               {Condition("is_public", query::FilterOp::GTE, "1"), Condition("dmm_cid", query::FilterOp::IS_NULL)},
               CountShapeC());
}

/**
 * @brief Reported only: a range cut at the middle of a unique column, where neither side is small.
 */
TEST_F(ListQueryBenchmarkTest, ReportsARangeAtTheMiddleOfAUniqueColumn) {
  BuildCorpus(kOneInAThousand);
  PrintHeader();
  MeasureShape("created_at < middle", {Condition("created_at", query::FilterOp::LT, kBoundaryMiddle)},
               static_cast<uint64_t>(kRows) / 2);
}

/**
 * @brief Reported only: the per-document, bitmap-entry and selecting paths for a range on either side of
 * kRangeBitmapMinCandidates candidates.
 */
TEST_F(ListQueryBenchmarkTest, ReportsBothFilterPathsAroundTheCandidateThreshold) {
  BuildCorpus(kOneInAThousand);
  const std::vector<storage::DocId> live = RoaringToVector(*LiveDocs());
  constexpr std::array<size_t, 6> kCandidateCounts = {1024, 2048, 4095, 4096, 8192, 16384};

  std::cout << "  " << std::left << std::setw(kRangeColumn) << "range" << std::right << std::setw(kCandidatesColumn)
            << "candidates" << std::setw(kMsColumn) << "per-doc min ms" << std::setw(kBitmapMsColumn)
            << "bitmap entry min ms" << std::setw(kMsColumn) << "selected min ms" << std::endl;
  for (const auto& [label, boundary] : {std::pair<const char*, std::string>{"created_at < 99%", kBoundary99},
                                        std::pair<const char*, std::string>{"created_at < middle", kBoundaryMiddle}}) {
    const std::vector<query::FilterCondition> filters = {Condition("created_at", query::FilterOp::LT, boundary)};
    for (const size_t count : kCandidateCounts) {
      std::vector<storage::DocId> candidates;
      const size_t stride = live.size() / count;
      for (size_t i = 0; i < count; ++i) {
        candidates.push_back(live[i * stride]);
      }
      std::vector<double> per_document;
      std::vector<double> bitmap;
      std::vector<double> selected;
      for (int run = 0; run < kRuns; ++run) {
        auto start = std::chrono::steady_clock::now();
        const auto by_document = ApplyFilters(candidates, filters, doc_store_.get());
        per_document.push_back(ElapsedMs(start, std::chrono::steady_clock::now()));

        start = std::chrono::steady_clock::now();
        auto narrowed = FilterBitmapCandidates(MakeRoaringFromVector(candidates), filters, doc_store_.get());
        ASSERT_TRUE(narrowed.has_value());
        const auto by_bitmap = RoaringToVector(**narrowed);
        bitmap.push_back(ElapsedMs(start, std::chrono::steady_clock::now()));

        start = std::chrono::steady_clock::now();
        const auto by_selection = ApplyFiltersWithBitmap(candidates, filters, doc_store_.get());
        selected.push_back(ElapsedMs(start, std::chrono::steady_clock::now()));

        EXPECT_EQ(by_bitmap, by_document);
        EXPECT_EQ(by_selection, by_document);
      }
      std::cout << "  " << std::left << std::setw(kRangeColumn) << label << std::right << std::setw(kCandidatesColumn)
                << count << std::fixed << std::setprecision(3) << std::setw(kMsColumn) << Min(per_document)
                << std::setw(kBitmapMsColumn) << Min(bitmap) << std::setw(kMsColumn) << Min(selected) << std::endl;
    }
  }
}

/**
 * @brief Reported only: a selective equality then a unique-column range, bitmap entry point vs per document.
 *
 * The bitmap entry point applies the non-range conditions first and evaluates a
 * range per document when fewer than kRangeBitmapMinCandidates candidates remain.
 */
TEST_F(ListQueryBenchmarkTest, ReportsSelectiveEqualityThenRangeThroughTheBitmapEntryPoint) {
  BuildCorpus(kOneInAThousand);
  std::cout << "  " << std::left << std::setw(kEqualityColumn) << "equality" << std::setw(kRangeColumn) << "range"
            << std::right << std::setw(kCandidatesColumn) << "candidates" << std::setw(kBitmapMsColumn)
            << "bitmap entry min ms" << std::setw(kMsColumn) << "per-doc min ms" << std::endl;
  for (const auto& equality :
       {Condition("author_id", query::FilterOp::EQ, "1234"), Condition("team_id", query::FilterOp::EQ, "77")}) {
    for (const auto& [label, boundary] :
         {std::pair<const char*, std::string>{"created_at < 99%", kBoundary99},
          std::pair<const char*, std::string>{"created_at < middle", kBoundaryMiddle}}) {
      const auto range = Condition("created_at", query::FilterOp::LT, boundary);
      size_t candidates = 0;
      std::vector<double> bitmap;
      std::vector<double> per_document;
      for (int run = 0; run < kRuns; ++run) {
        RoaringBitmapPtr live = LiveDocs();
        auto start = std::chrono::steady_clock::now();
        auto both = FilterBitmapCandidates(std::move(live), {equality, range}, doc_store_.get());
        ASSERT_TRUE(both.has_value());
        bitmap.push_back(ElapsedMs(start, std::chrono::steady_clock::now()));

        live = LiveDocs();
        start = std::chrono::steady_clock::now();
        auto equal_rows = FilterBitmapCandidates(std::move(live), {equality}, doc_store_.get());
        ASSERT_TRUE(equal_rows.has_value());
        const std::vector<storage::DocId> narrowed = RoaringToVector(**equal_rows);
        const auto by_document = ApplyFilters(narrowed, {range}, doc_store_.get());
        per_document.push_back(ElapsedMs(start, std::chrono::steady_clock::now()));

        candidates = narrowed.size();
        EXPECT_EQ(RoaringToVector(**both), by_document);
      }
      std::cout << "  " << std::left << std::setw(kEqualityColumn) << (equality.column + " = " + equality.value)
                << std::setw(kRangeColumn) << label << std::right << std::setw(kCandidatesColumn) << candidates
                << std::fixed << std::setprecision(3) << std::setw(kBitmapMsColumn) << Min(bitmap)
                << std::setw(kMsColumn) << Min(per_document) << std::endl;
    }
  }
}

}  // namespace
}  // namespace mygramdb::server::search_pipeline
