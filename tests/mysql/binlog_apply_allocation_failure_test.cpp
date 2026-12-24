/**
 * @file binlog_apply_allocation_failure_test.cpp
 * @brief Running out of memory while a row is applied or a snapshot is built leaves the table whole
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <string>
#include <vector>

#include "binlog_test_fixtures.h"

namespace {

/// Long enough that no other allocation on the apply path has this size.
constexpr size_t kFilterValueLength = 40000;
constexpr size_t kPrimaryKeyLength = 50000;
constexpr size_t kAllocationSlack = 64;
/// N-gram size of the tests that fail inside the index, so that a term is told from every other allocation by its
/// size. One below a multiple of 16, which no standard library rounds further.
constexpr size_t kLongTermLength = 10015;

/// Only allocations of this size range count.
std::atomic<size_t> g_smallest_failing{0};
std::atomic<size_t> g_largest_failing{0};
/// Counted allocations still allowed before exactly one fails; negative never fails.
std::atomic<int64_t> g_allowance{-1};
/// Whether every allocation of any size fails once the counted one did.
std::atomic<bool> g_memory_stays_exhausted{false};
/// Only this thread's allocations count; null counts every thread's.
std::atomic<const char*> g_failing_thread{nullptr};
thread_local const char t_thread_mark = 0;

/// The largest allocation asked for since this was last set to zero.
std::atomic<size_t> g_largest_requested{0};

struct SizeRange {
  size_t smallest;
  size_t largest;
};

/// A string's allocation: its terminator, and the rounding a library may add.
constexpr SizeRange StringOfLength(size_t length) {
  return {length + 1, length + kAllocationSlack};
}

/// The strings of long terms. Hash tables must not be hit: one whose growth failed cannot be destroyed.
constexpr SizeRange kLongTerms = {kLongTermLength + 1, kLongTermLength + 1};

/// @p text padded to one term of @p term_length for each of its bigrams.
std::string PadToTerms(const std::string& text, size_t term_length) {
  return std::string(term_length - 2, text.front()) + text;
}

std::vector<std::string> TermsOf(const std::string& padded_text, size_t term_length) {
  std::vector<std::string> terms;
  for (size_t i = 0; i + term_length <= padded_text.size(); ++i) {
    terms.push_back(padded_text.substr(i, term_length));
  }
  return terms;
}

void FailAllocation(SizeRange sizes, int64_t allowance) {
  g_smallest_failing = sizes.smallest;
  g_largest_failing = sizes.largest;
  g_allowance = allowance;
}

bool ShouldFail(size_t size) noexcept {
  const char* failing_thread = g_failing_thread.load();
  if (failing_thread != nullptr && failing_thread != &t_thread_mark) {
    return false;
  }
  if (g_memory_stays_exhausted.load() && g_allowance.load() == -1) {
    return true;
  }
  if (size < g_smallest_failing.load() || size > g_largest_failing.load()) {
    return false;
  }
  return g_allowance.load() >= 0 && g_allowance.fetch_sub(1) == 0;
}

}  // namespace

void* operator new(size_t size) {
  if (size > g_largest_requested.load(std::memory_order_relaxed)) {
    g_largest_requested.store(size, std::memory_order_relaxed);
  }
  void* ptr = ShouldFail(size) ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (ptr == nullptr) {
    throw std::bad_alloc();
  }
  return ptr;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
void* operator new(size_t size, const std::nothrow_t& /*tag*/) noexcept {
  try {
    return ::operator new(size);
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* ptr) noexcept {
  std::free(ptr);
}

[[gnu::noinline]] void operator delete(void* ptr, size_t) noexcept {
  std::free(ptr);
}

#ifdef USE_MYSQL

#include <spdlog/sinks/callback_sink.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>

#include "absl/container/flat_hash_map.h"
#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "fake_mysql_server.h"
#include "index/index.h"
#include "mysql/binlog_event_processor.h"
#include "mysql/connection.h"
#include "query/query_normalizer.h"
#include "replication_source_session.h"
#include "server/mock_binlog_reader.h"
#include "server/sync_operation_manager.h"
#include "support/cache_insert.h"
#include "utils/hash_utils.h"

using namespace binlog_test;

namespace {

/// Allocations of @p sizes that @p run makes.
template <typename Run>
int64_t CountAllocations(SizeRange sizes, Run run) {
  constexpr int64_t kEnough = 1000000;
  FailAllocation(sizes, kEnough);
  run();
  return kEnough - g_allowance.exchange(-1);
}

/// From here on every allocation of the calling thread fails, until EndMemoryGone().
void BeginMemoryGone() noexcept {
  g_failing_thread = &t_thread_mark;
  g_allowance = -1;
  g_memory_stays_exhausted = true;
}

void EndMemoryGone() noexcept {
  g_memory_stays_exhausted = false;
  g_failing_thread = nullptr;
}

constexpr const char* kAppliedGtid = "ffffffff-0000-0000-0000-000000000001:1";

/// Enough cached results of one table that the lists a table clear builds are told from other allocations by size.
constexpr size_t kCachedResults = 1021;
/// The list of the table's cached keys, allocated before the clear removes anything.
constexpr SizeRange kKeysToClear = {kCachedResults * sizeof(cache::CacheKey), kCachedResults * sizeof(cache::CacheKey)};
/// The last growth of the list of removed entries, half way through the clear.
constexpr SizeRange kRemovedEntries = {1024 * sizeof(cache::CacheEntryIdentity),
                                       1024 * sizeof(cache::CacheEntryIdentity)};

query::Query CachedQuery(const std::string& table, size_t number) {
  const std::string text = "cached" + std::to_string(number);
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = table;
  query.search_text = text;
  const cache::CacheKey key = cache::CacheKeyGenerator::Generate(text);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = text;
  query.cache_key_is_canonical = true;
  return query;
}

size_t CountCachedResults(cache::CacheManager& cache, const std::string& table) {
  size_t found = 0;
  for (size_t i = 0; i < kCachedResults; ++i) {
    found += cache.Lookup(CachedQuery(table, i)).has_value() ? 1 : 0;
  }
  return found;
}

void FillCache(cache::CacheManager& cache, const std::string& table) {
  for (size_t i = 0; i < kCachedResults; ++i) {
    mygramdb::testing::InsertCacheEntry(cache, CachedQuery(table, i), {1, 2}, {"ca"}, 15.0, 2, 1, true);
  }
}

class BinlogApplyAllocationFailureTest : public BinlogReaderFixture {
 protected:
  void TearDown() override {
    g_allowance = -1;
    BinlogReaderFixture::TearDown();
  }

  /// An UPDATE that moves the row from key 1 to key 2 and carries a long string filter.
  std::unique_ptr<BinlogEvent> MakeKeyChange() {
    auto event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::UPDATE, "2", 1, "after text"));
    event->old_primary_key = "1";
    event->old_text = "before text";
    event->filters["category"] = std::string(kFilterValueLength, 'x');
    return event;
  }

  /// Run the worker thread over one event until it stops by itself or has drained the queue.
  bool WorkerStopsOn(std::unique_ptr<BinlogEvent> event) {
    ReaderAccess::ShouldStop(*reader_) = false;
    {
      std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
      ReaderAccess::EventQueue(*reader_).push(std::move(event));
    }
    const uint64_t processed_before = reader_->GetProcessedEvents();
    std::thread worker([this]() { ReaderAccess::WorkerThreadFunc(*reader_); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!ReaderAccess::ShouldStop(*reader_).load() && reader_->GetProcessedEvents() == processed_before &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const bool stopped = ReaderAccess::ShouldStop(*reader_).exchange(true);
    ReaderAccess::WakeQueueWaiters(*reader_);
    worker.join();
    ReaderAccess::ShouldStop(*reader_) = false;
    return stopped;
  }
};

/**
 * @brief A key change copies the row's filters for the delete and the insert it
 *        becomes. Either copy failing stops replication before the row changes.
 */
TEST_F(BinlogApplyAllocationFailureTest, AKeyChangeWhoseFiltersCannotBeCopiedStopsReplication) {
  ReaderAccess::CurrentGtid(*reader_) = kAppliedGtid;
  ASSERT_FALSE(WorkerStopsOn(std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1, "before text"))));
  ASSERT_TRUE(doc_store_.GetDocId("1").has_value());

  for (const int64_t copies_before_failure : {0, 1}) {
    SCOPED_TRACE(copies_before_failure);
    auto event = MakeKeyChange();
    FailAllocation(StringOfLength(kFilterValueLength), copies_before_failure);
    EXPECT_TRUE(WorkerStopsOn(std::move(event)));
    ASSERT_EQ(g_allowance.load(), -1) << "the injected failure was not reached";

    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
    EXPECT_EQ(reader_->GetCurrentGTID(), kAppliedGtid);
    EXPECT_TRUE(doc_store_.GetDocId("1").has_value());
    EXPECT_FALSE(doc_store_.GetDocId("2").has_value());
  }

  // Nothing was half applied, so the same event applies once memory is back.
  EXPECT_FALSE(WorkerStopsOn(MakeKeyChange()));
  EXPECT_FALSE(doc_store_.GetDocId("1").has_value());
  EXPECT_TRUE(doc_store_.GetDocId("2").has_value());
}

/// Where a hash table of the index or the store grows, taken from a table of the same type.
struct GrowthPoint {
  size_t entries;        ///< Entries it holds when the next one makes it grow
  SizeRange allocation;  ///< What it then asks for
};

template <typename Value>
using MapByString = absl::flat_hash_map<std::string, Value, mygram::utils::TransparentStringHash,
                                        mygram::utils::TransparentStringEqual>;

template <typename Map>
SizeRange AllocationOfReserve(Map& map, size_t entries) {
  g_largest_requested = 0;
  map.reserve(entries);
  const size_t size = g_largest_requested;
  return {size, size};
}

/// The first growth past enough entries that nothing else on the apply path is as large.
template <typename Map>
GrowthPoint NextGrowth() {
  constexpr size_t kEnoughEntries = 100;
  Map map;
  while (true) {
    const size_t capacity = map.capacity();
    const SizeRange allocation = AllocationOfReserve(map, map.size() + 1);
    if (map.size() >= kEnoughEntries && map.capacity() != capacity) {
      return {map.size(), allocation};
    }
    if constexpr (std::is_same_v<typename Map::key_type, std::string>) {
      map.try_emplace(std::to_string(map.size()));
    } else {
      map.try_emplace(static_cast<DocId>(map.size() + 1));
    }
  }
}

/**
 * @brief A table of the live index or store that cannot grow is broken for every search, so the process ends;
 *        any other failure on the same row stops replication.
 */
class BinlogApplyGrowthTest : public BinlogApplyAllocationFailureTest {
 protected:
  using Growths = std::vector<std::pair<SizeRange, int64_t>>;  ///< Each size with the tables that ask for it

  void SetUp() override {
    BinlogApplyAllocationFailureTest::SetUp();
    ReaderAccess::CurrentGtid(*reader_) = kAppliedGtid;
    ASSERT_EQ(by_doc_id_.entries, by_key_.entries);
    ASSERT_EQ(by_doc_id_.entries, filters_.entries);
    ASSERT_EQ(by_doc_id_.entries, terms_.entries);
  }

  /// One bigram that no other row has.
  static std::string Bigram(size_t row) {
    return {static_cast<char>('a' + row / 26), static_cast<char>('a' + row % 26)};
  }

  std::unique_ptr<BinlogEvent> Row(BinlogEventType type, size_t row, const std::string& text) {
    return std::make_unique<BinlogEvent>(MakeEvent(type, "key" + std::to_string(row), 1, text));
  }

  /// As many rows as every table takes without growing once more, with one term each.
  void FillUpToTheGrowth() {
    for (size_t row = 0; row < by_doc_id_.entries; ++row) {
      ASSERT_FALSE(WorkerStopsOn(Row(BinlogEventType::INSERT, row, Bigram(row))));
    }
    ASSERT_EQ(doc_store_.Size(), by_doc_id_.entries);
    ASSERT_EQ(index_.TermCount(), terms_.entries);
  }

  /// Refuse each growth that @p event causes in turn. One that it does not cause would let the process live.
  void ExpectEveryRefusedGrowthEndsTheProcess(const BinlogEvent& event, const Growths& growths) {
    for (const auto& [allocation, tables] : growths) {
      for (int64_t table = 0; table < tables; ++table) {
        SCOPED_TRACE("table " + std::to_string(table) + " that asks for " + std::to_string(allocation.largest));
        const auto apply = [&, sizes = allocation, before = table] {
          auto copy = std::make_unique<BinlogEvent>(event);
          FailAllocation(sizes, before);
          WorkerStopsOn(std::move(copy));
        };
        EXPECT_EXIT(apply(), ::testing::KilledBySignal(SIGABRT), "could not enlarge an in-memory index or document");
      }
    }
    EXPECT_FALSE(WorkerStopsOn(std::make_unique<BinlogEvent>(event))) << "the row is refused with memory too";
  }

  const GrowthPoint by_doc_id_ = NextGrowth<absl::flat_hash_map<DocId, std::string>>();
  const GrowthPoint by_key_ = NextGrowth<MapByString<DocId>>();
  const GrowthPoint filters_ = NextGrowth<absl::flat_hash_map<DocId, storage::DocumentFilterValues>>();
  const GrowthPoint terms_ = NextGrowth<MapByString<std::shared_ptr<index::PostingList>>>();
};

using BinlogApplyGrowthDeathTest = BinlogApplyGrowthTest;

TEST_F(BinlogApplyGrowthDeathTest, AnInsertThatCannotEnlargeATableEndsTheProcess) {
  FillUpToTheGrowth();
  // By document: the keys, the stored text and the original text; by key: the documents.
  ASSERT_EQ(by_doc_id_.allocation.largest, by_key_.allocation.largest);
  ExpectEveryRefusedGrowthEndsTheProcess(
      *Row(BinlogEventType::INSERT, by_doc_id_.entries, "zz"),
      {{by_doc_id_.allocation, 4}, {filters_.allocation, 1}, {terms_.allocation, 1}});
}

TEST_F(BinlogApplyGrowthDeathTest, AnUpdateThatCannotEnlargeTheIndexEndsTheProcess) {
  FillUpToTheGrowth();
  ExpectEveryRefusedGrowthEndsTheProcess(*Row(BinlogEventType::UPDATE, 0, Bigram(0) + "9"), {{terms_.allocation, 1}});
}

TEST_F(BinlogApplyGrowthDeathTest, AnUpdateThatGivesARowItsFirstTextEndsTheProcess) {
  ASSERT_FALSE(WorkerStopsOn(Row(BinlogEventType::INSERT, terms_.entries, "")));
  for (size_t row = 0; row < by_doc_id_.entries; ++row) {
    ASSERT_FALSE(WorkerStopsOn(Row(BinlogEventType::INSERT, row, Bigram(row))));
  }
  ExpectEveryRefusedGrowthEndsTheProcess(*Row(BinlogEventType::UPDATE, terms_.entries, "zz"),
                                         {{by_doc_id_.allocation, 2}});
}

TEST_F(BinlogApplyGrowthDeathTest, AnUpdateThatGivesARowItsFirstFiltersEndsTheProcess) {
  auto bare = Row(BinlogEventType::INSERT, filters_.entries, "zz");
  bare->filters.clear();
  ASSERT_FALSE(WorkerStopsOn(std::move(bare)));
  for (size_t row = 0; row < filters_.entries; ++row) {
    ASSERT_FALSE(WorkerStopsOn(Row(BinlogEventType::INSERT, row, Bigram(row))));
  }
  ExpectEveryRefusedGrowthEndsTheProcess(*Row(BinlogEventType::UPDATE, filters_.entries, "zz"),
                                         {{filters_.allocation, 1}});
}

TEST_F(BinlogApplyGrowthDeathTest, AnUpdateThatAddsAFilterColumnEndsTheProcess) {
  constexpr size_t kColumns = 100;
  const auto with_columns = [this](BinlogEventType type, size_t columns) {
    auto event = Row(type, 0, "zz");
    for (size_t column = event->filters.size(); column < columns; ++column) {
      event->filters["column" + std::to_string(column)] = static_cast<int64_t>(column);
    }
    return event;
  };
  ASSERT_FALSE(WorkerStopsOn(with_columns(BinlogEventType::INSERT, kColumns)));
  // The store makes room for every column of a row before it looks which ones are new.
  MapByString<storage::FilterColumnId> column_ids;
  column_ids.reserve(kColumns);
  for (size_t column = 0; column < kColumns; ++column) {
    column_ids.try_emplace(std::to_string(column));
  }
  const SizeRange growth = AllocationOfReserve(column_ids, kColumns + kColumns + 1);
  ExpectEveryRefusedGrowthEndsTheProcess(*with_columns(BinlogEventType::UPDATE, kColumns + 1), {{growth, 1}});
}

TEST_F(BinlogApplyGrowthTest, AFailureOutsideTheTablesOnTheSameRowStopsReplication) {
  FillUpToTheGrowth();
  // One term however long it is, so the row still makes every table grow.
  const auto event = Row(BinlogEventType::INSERT, by_doc_id_.entries, std::string(kFilterValueLength, 'z'));
  auto copy = std::make_unique<BinlogEvent>(*event);
  FailAllocation(StringOfLength(kFilterValueLength), 0);
  EXPECT_TRUE(WorkerStopsOn(std::move(copy)));
  ASSERT_EQ(g_allowance.load(), -1) << "the injected failure was not reached";
  EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
  EXPECT_EQ(reader_->GetCurrentGTID(), kAppliedGtid);
  EXPECT_EQ(doc_store_.Size(), by_doc_id_.entries);
  EXPECT_EQ(index_.TermCount(), terms_.entries);

  EXPECT_FALSE(WorkerStopsOn(std::make_unique<BinlogEvent>(*event)));
  EXPECT_EQ(doc_store_.Size(), by_doc_id_.entries + 1);
  EXPECT_EQ(index_.TermCount(), terms_.entries + 1);
}

/**
 * @brief Applying one row, cut short anywhere, leaves the row as it was or wholly
 *        applied, and replaying it ends where applying it once does.
 *
 * Replication replays the transaction because its GTID was never acknowledged,
 * so a replay is the same event applied again to what the failure left behind.
 */
class BinlogApplyReplayTest : public BinlogReaderFixture {
 protected:
  explicit BinlogApplyReplayTest(size_t term_length = 2)
      : term_length_(term_length), index_(static_cast<int>(term_length)) {}

  static constexpr const char* kNeighbourText = "neighbour";
  static constexpr const char* kOldText = "qrstuv";
  static constexpr const char* kNewText = "xyzw";

  /// Everything a row is part of. Postings name documents by key, because a retried insert gets a new id.
  struct TableState {
    std::map<std::string, std::optional<std::string>> stored_texts;
    std::map<std::string, std::vector<std::string>> postings;
    size_t document_count;
    size_t term_count;
    size_t posting_count;
    uint64_t counted_documents;
    uint64_t counted_length;

    bool operator==(const TableState& other) const {
      return stored_texts == other.stored_texts && postings == other.postings &&
             document_count == other.document_count && term_count == other.term_count &&
             posting_count == other.posting_count && counted_documents == other.counted_documents &&
             counted_length == other.counted_length;
    }
  };

  void SetUp() override {
    BinlogReaderFixture::SetUp();
    StartOver();
  }

  void TearDown() override {
    g_allowance = -1;
    BinlogReaderFixture::TearDown();
  }

  /// Empty tables but for one row the tested event does not touch.
  void StartOver() {
    index_.Clear();
    doc_store_.Clear();
    stats_.Reset();
    ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "neighbour", 1, Text(kNeighbourText))));
  }

  bool Apply(const BinlogEvent& event, cache::CacheManager* cache_manager = nullptr) {
    try {
      return BinlogEventProcessor::ProcessEvent(event, index_, doc_store_, table_config_, config::MysqlConfig{},
                                                nullptr, cache_manager, &stats_);
    } catch (const std::bad_alloc&) {
      return false;
    }
  }

  std::string Text(const std::string& text) const { return PadToTerms(text, term_length_); }
  std::vector<std::string> Terms(const std::string& text) const { return TermsOf(Text(text), term_length_); }

  TableState Observe(const std::string& primary_key) {
    TableState state{};
    for (const std::string& key : {primary_key, std::string("neighbour")}) {
      if (const auto doc_id = doc_store_.GetDocId(key)) {
        state.stored_texts[key] = doc_store_.GetNormalizedText(*doc_id);
      }
    }
    for (const char* text : {kNeighbourText, kOldText, kNewText}) {
      for (const std::string& term : Terms(text)) {
        for (const DocId doc_id : index_.SearchOr({term})) {
          state.postings[term].push_back(doc_store_.GetPrimaryKey(doc_id).value_or("no such document"));
        }
      }
    }
    const auto statistics = index_.GetStatistics();
    state.document_count = doc_store_.Size();
    state.term_count = statistics.total_terms;
    state.posting_count = statistics.total_postings;
    state.counted_documents = stats_.doc_count.load();
    state.counted_length = stats_.total_doc_length.load();
    return state;
  }

  /// Fail each allocation of @p sizes in turn and replay after every failure, until none is left to fail.
  template <typename Prepare>
  void CutShortEverywhere(SizeRange sizes, const BinlogEvent& event, Prepare prepare) {
    StartOver();
    prepare();
    const TableState before = Observe(event.primary_key);
    ASSERT_TRUE(Apply(event));
    const TableState after = Observe(event.primary_key);
    ASSERT_FALSE(before == after);

    constexpr int64_t kMaxFailures = 500;
    int64_t failures = 0;
    int64_t undone = 0;
    for (; failures < kMaxFailures; ++failures) {
      SCOPED_TRACE("allocation " + std::to_string(failures));
      StartOver();
      prepare();
      FailAllocation(sizes, failures);
      const bool applied = Apply(event);
      const bool reached = g_allowance.exchange(-1) == -1;
      const TableState left = Observe(event.primary_key);
      if (!reached) {
        EXPECT_TRUE(applied);
        break;
      }
      const bool is_undone = left == before;
      undone += is_undone ? 1 : 0;
      EXPECT_TRUE(left == after || (!applied && is_undone)) << "the row was left half applied";
      EXPECT_TRUE(Apply(event)) << "the replay was refused";
      EXPECT_TRUE(Observe(event.primary_key) == after) << "the replay ended elsewhere than a clean apply";
    }
    EXPECT_GT(undone, 0) << "no failure came before the row was applied, so no undo was tested";
    EXPECT_LT(failures, kMaxFailures);
  }

  /// Apply @p event with memory gone from the allocation of @p sizes after the first @p allowance ones.
  void ApplyWithMemoryGone(SizeRange sizes, int64_t allowance, const BinlogEvent& event) {
    g_memory_stays_exhausted = true;
    FailAllocation(sizes, allowance);
    static_cast<void>(Apply(event));
  }

  const size_t term_length_;
  index::Index index_;  ///< In place of the fixture's, whose terms are bigrams
  server::BM25Stats stats_;
};

class BinlogApplyLongTermTest : public BinlogApplyReplayTest {
 protected:
  BinlogApplyLongTermTest() : BinlogApplyReplayTest(kLongTermLength) {}
};

TEST_F(BinlogApplyReplayTest, ACleanApplyIsStoredSearchableAndCounted) {
  ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kNewText)));
  const TableState state = Observe("1");
  EXPECT_EQ(state.stored_texts.at("1"), kNewText);
  for (const std::string& term : Terms(kNewText)) {
    EXPECT_EQ(state.postings.at(term), std::vector<std::string>{"1"}) << term;
  }
  EXPECT_EQ(state.counted_documents, 2U);
  EXPECT_EQ(state.counted_length, std::string(kNeighbourText).size() + std::string(kNewText).size());
}

TEST_F(BinlogApplyLongTermTest, AnInsertCutShortInTheIndexIsUndoneAndReplays) {
  CutShortEverywhere(kLongTerms, MakeEvent(BinlogEventType::INSERT, "1", 1, Text(kNewText)), [] {});
}

TEST_F(BinlogApplyReplayTest, AnInsertCutShortInTheStoreIsUndoneAndReplays) {
  const std::string primary_key(kPrimaryKeyLength, 'k');
  CutShortEverywhere(StringOfLength(kPrimaryKeyLength), MakeEvent(BinlogEventType::INSERT, primary_key, 1, kNewText),
                     [] {});
}

TEST_F(BinlogApplyLongTermTest, AnUpdateCutShortInTheIndexIsUndoneAndReplays) {
  CutShortEverywhere(kLongTerms, MakeEvent(BinlogEventType::UPDATE, "1", 1, Text(kNewText)),
                     [this] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, Text(kOldText)))); });
}

TEST_F(BinlogApplyReplayTest, AnUpdateCutShortInTheStoreIsUndoneAndReplays) {
  const std::string text(kFilterValueLength, 'x');
  CutShortEverywhere(StringOfLength(kFilterValueLength), MakeEvent(BinlogEventType::UPDATE, "1", 1, text),
                     [this] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kOldText))); });
}

TEST_F(BinlogApplyReplayTest, ADeleteCutShortInTheStoreIsUndoneAndReplays) {
  const std::string primary_key(kPrimaryKeyLength, 'k');
  CutShortEverywhere(
      StringOfLength(kPrimaryKeyLength), MakeEvent(BinlogEventType::DELETE, primary_key, 1, kOldText),
      [this, &primary_key] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, primary_key, 1, kOldText))); });
}

TEST_F(BinlogApplyReplayTest, AClearedTableCutShortKeepsEverythingOrNothing) {
  constexpr SizeRange kAnySize = {0, std::numeric_limits<size_t>::max()};
  CutShortEverywhere(kAnySize, BinlogEvent::CreateDDL(table_config_, "TRUNCATE TABLE " + table_config_.name),
                     [this] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kOldText))); });
}

/**
 * @brief Postings of a text the store never kept cannot be put back: after the
 *        failure the row is stored but found by neither text, until the replay.
 */
TEST_F(BinlogApplyLongTermTest, AnUpdateOfARowWithoutStoredTextIsNotFoundUntilTheReplay) {
  const BinlogEvent update = MakeEvent(BinlogEventType::UPDATE, "1", 1, Text(kNewText));
  const auto store_without_text = [this] {
    StartOver();
    doc_store_.SetStoreTexts(false);
    ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(MakeEvent(BinlogEventType::INSERT, "1", 1, Text(kOldText)), index_,
                                                   doc_store_, table_config_, config::MysqlConfig{}, nullptr, nullptr,
                                                   nullptr));
    doc_store_.SetStoreTexts(true);
  };
  store_without_text();
  const int64_t terms = CountAllocations(kLongTerms, [&] { ASSERT_TRUE(Apply(update)); });
  store_without_text();

  FailAllocation(kLongTerms, terms - 1);  // The index's copy of the last new term.
  EXPECT_FALSE(Apply(update));
  ASSERT_EQ(g_allowance.load(), -1) << "the injected failure was not reached";
  EXPECT_TRUE(doc_store_.GetDocId("1").has_value());
  EXPECT_TRUE(index_.SearchOr(Terms(kOldText)).empty());
  EXPECT_TRUE(index_.SearchOr(Terms(kNewText)).empty());
  EXPECT_EQ(stats_.doc_count.load(), 1U);

  EXPECT_TRUE(Apply(update));
  const TableState replayed = Observe("1");
  EXPECT_EQ(replayed.stored_texts.at("1"), Text(kNewText));
  EXPECT_EQ(index_.SearchAnd(Terms(kNewText)), std::vector<DocId>{*doc_store_.GetDocId("1")});
  EXPECT_EQ(replayed.counted_documents, 2U);
}

/**
 * @brief A row whose processing throws leaves no cached result behind, whether
 *        the row was undone or was applied and only its cache invalidation failed
 */
class BinlogApplyCacheTest : public BinlogApplyReplayTest {
 protected:
  static constexpr const char* kCachedTerm = "xy";
  static constexpr size_t kLongTextLength = 20000;

  void SetUp() override {
    BinlogApplyReplayTest::SetUp();
    config::CacheConfig cache_config;
    cache_config.enabled = true;
    cache_config.max_memory_bytes = 10 * 1024 * 1024;
    cache::NgramConfig ngrams{};
    ngrams.ngram_size = index_.GetNgramSize();
    ngrams.kanji_ngram_size = index_.GetKanjiNgramSize();
    ngrams.cross_boundary_ngrams = index_.GetCrossBoundaryNgrams();
    cache_ = std::make_unique<cache::CacheManager>(cache_config, cache::NgramConfigMap{{table_config_.name, ngrams}});
    query_.type = query::QueryType::SEARCH;
    query_.table = table_config_.name;
    query_.search_text = kCachedTerm;
    query_.limit = 100;
    query_.cache_key_discriminator =
        cache::QueryNormalizer::Normalize(query_, [this](std::string_view text) { return index_.NormalizeText(text); });
    const cache::CacheKey key = cache::CacheKeyGenerator::Generate(query_.cache_key_discriminator);
    query_.cache_key = std::make_pair(key.hash_high, key.hash_low);
    query_.cache_key_is_canonical = true;
  }

  void TearDown() override {
    g_allowance = -1;
    cache_.reset();
    BinlogApplyReplayTest::TearDown();
  }

  /// Found by the cached term, and long enough that only its n-gram lists are as large as LongTextNgrams().
  static std::string LongText() { return kCachedTerm + std::string(kLongTextLength, 'z'); }

  static SizeRange LongTextNgrams() { return {kLongTextLength * sizeof(uint64_t), SIZE_MAX}; }

  std::vector<DocId> Search() { return index_.SearchAnd({kCachedTerm}); }

  void CacheTheSearch() {
    ASSERT_TRUE(mygramdb::testing::InsertCacheEntry(*cache_, query_, Search(), {kCachedTerm}, 15.0,
                                                    index_.GetNgramSize(), index_.GetKanjiNgramSize(),
                                                    index_.GetCrossBoundaryNgrams()));
    ASSERT_TRUE(cache_->Lookup(query_).has_value());
  }

  template <typename Prepare>
  void CutShortEverywhere(const BinlogEvent& event, Prepare prepare) {
    constexpr int64_t kMaxFailures = 100;
    int64_t failures = 0;
    int undone = 0;
    int applied_without_invalidation = 0;
    for (; failures < kMaxFailures; ++failures) {
      SCOPED_TRACE("allocation " + std::to_string(failures));
      StartOver();
      cache_->ClearTable(table_config_.name);
      ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "other", 1, kNewText)));
      prepare();
      const std::vector<DocId> before = Search();
      CacheTheSearch();

      FailAllocation(LongTextNgrams(), failures);
      const bool applied = Apply(event, cache_.get());
      const bool reached = g_allowance.exchange(-1) == -1;
      if (!reached) {
        EXPECT_TRUE(applied);
        EXPECT_FALSE(cache_->Lookup(query_).has_value());
        break;
      }
      ASSERT_FALSE(applied);
      EXPECT_FALSE(cache_->Lookup(query_).has_value()) << "a cached result survived the failure";
      ++(Search() == before ? undone : applied_without_invalidation);

      // What a search caches before the replay must not outlive the replay either.
      CacheTheSearch();
      EXPECT_TRUE(Apply(event, cache_.get())) << "the replay was refused";
      EXPECT_NE(Search(), before);
      if (const auto cached = cache_->Lookup(query_); cached.has_value()) {
        EXPECT_EQ(*cached, Search()) << "a stale result is served after the replay";
      }
    }
    EXPECT_LT(failures, kMaxFailures);
    EXPECT_GT(undone, 0);
    EXPECT_GT(applied_without_invalidation, 0);
  }

  std::unique_ptr<cache::CacheManager> cache_;
  query::Query query_;
};

TEST_F(BinlogApplyCacheTest, AnInsertThatThrowsLeavesNoCachedResult) {
  CutShortEverywhere(MakeEvent(BinlogEventType::INSERT, "1", 1, LongText()), [] {});
}

TEST_F(BinlogApplyCacheTest, AnUpdateThatThrowsLeavesNoCachedResult) {
  CutShortEverywhere(MakeEvent(BinlogEventType::UPDATE, "1", 1, LongText()),
                     [this] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kOldText))); });
}

TEST_F(BinlogApplyCacheTest, ADeleteThatThrowsLeavesNoCachedResult) {
  CutShortEverywhere(MakeEvent(BinlogEventType::DELETE, "1", 1, LongText()),
                     [this] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, LongText()))); });
}

TEST_F(BinlogApplyCacheTest, ATableClearCutShortAtAnyStepIsFinished) {
  const BinlogEvent truncate = BinlogEvent::CreateDDL(table_config_, "TRUNCATE TABLE " + table_config_.name);
  for (const SizeRange step : {kKeysToClear, kRemovedEntries}) {
    SCOPED_TRACE("allocation of " + std::to_string(step.smallest));
    StartOver();
    FillCache(*cache_, table_config_.name);
    ASSERT_EQ(CountCachedResults(*cache_, table_config_.name), kCachedResults);

    FailAllocation(step, 0);
    EXPECT_FALSE(Apply(truncate, cache_.get()));
    ASSERT_EQ(g_allowance.exchange(-1), -1) << "the injected failure was not reached";
    EXPECT_EQ(CountCachedResults(*cache_, table_config_.name), 0U);
    EXPECT_EQ(cache_->GetTrackedInvalidationEntries(), 0U);
  }
}

using BinlogApplyCacheDeathTest = BinlogApplyCacheTest;

TEST_F(BinlogApplyCacheDeathTest, AClearThatFailsEndsTheProcess) {
  const BinlogEvent insert = MakeEvent(BinlogEventType::INSERT, "1", 1, LongText());
  const int64_t lists_of_the_index = CountAllocations(LongTextNgrams(), [&] { ASSERT_TRUE(Apply(insert)); });
  StartOver();
  CacheTheSearch();
  const auto apply_with_memory_gone_at_the_invalidation = [&] {
    g_memory_stays_exhausted = true;
    FailAllocation(LongTextNgrams(), lists_of_the_index);
    static_cast<void>(Apply(insert, cache_.get()));
  };
  EXPECT_EXIT(apply_with_memory_gone_at_the_invalidation(), ::testing::KilledBySignal(SIGABRT), "");
}

using BinlogApplyReplayDeathTest = BinlogApplyLongTermTest;

TEST_F(BinlogApplyReplayDeathTest, AnUndoThatFailsEndsTheProcess) {
  const auto aborts = ::testing::KilledBySignal(SIGABRT);
  const std::string primary_key(kPrimaryKeyLength, 'k');
  const auto store_two_rows = [&] {
    StartOver();
    ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, Text(kOldText))));
    ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, primary_key, 1, Text(kOldText))));
  };
  const auto last_term_of = [&](const BinlogEvent& event) {
    store_two_rows();
    return CountAllocations(kLongTerms, [&] { ASSERT_TRUE(Apply(event)); }) - 1;
  };
  const BinlogEvent insert = MakeEvent(BinlogEventType::INSERT, "2", 1, Text(kNewText));
  const BinlogEvent update = MakeEvent(BinlogEventType::UPDATE, "1", 1, Text(kNewText));
  const BinlogEvent remove = MakeEvent(BinlogEventType::DELETE, primary_key, 1, Text(kOldText));
  const int64_t last_of_insert = last_term_of(insert);
  const int64_t last_of_update = last_term_of(update);
  store_two_rows();
  EXPECT_EXIT(ApplyWithMemoryGone(kLongTerms, last_of_insert, insert), aborts, "");
  EXPECT_EXIT(ApplyWithMemoryGone(kLongTerms, last_of_update, update), aborts, "");
  EXPECT_EXIT(ApplyWithMemoryGone(StringOfLength(kPrimaryKeyLength), 0, remove), aborts, "");
}

/**
 * @brief A SYNC whose snapshot build runs out of memory fails and leaves the live table as it was
 */
TEST(SnapshotBuildAllocationFailureTest, ASyncCutShortInTheIndexLeavesTheLiveTableUntouched) {
  using Row = std::vector<std::optional<std::string>>;
  const auto padded = [](const char* text) { return PadToTerms(text, kLongTermLength); };
  const std::string live_text = padded("live");
  const std::vector<std::string> live_terms = TermsOf(live_text, kLongTermLength);
  std::vector<std::string> snapshot_terms = TermsOf(padded("abcdef"), kLongTermLength);
  for (auto& term : TermsOf(padded("uvwxyz"), kLongTermLength)) {
    snapshot_terms.push_back(std::move(term));
  }
  mygramdb::mysql::testing::FakeMysqlServer::Session session;
  session.answers = {{"@@GLOBAL.gtid_mode", {Row{"ON"}}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}},
                     {"@@GLOBAL.gtid_executed", {Row{kAppliedGtid}}},
                     {"ORDER BY", {Row{"1", padded("abcdef")}, Row{"2", padded("uvwxyz")}}, {"id", "content"}}};
  mygramdb::mysql::testing::FakeMysqlServer source({session});

  config::Config config;
  config.mysql.host = "127.0.0.1";
  config.mysql.port = source.port();
  config.mysql.user = "test";
  config.mysql.database = "app";
  config.replication.enable = false;

  const auto set_up_live_table = [&](server::TableContext& table) {
    table.name = "articles";
    table.config.name = "articles";
    table.config.database = "app";
    table.config.primary_key = "id";
    table.config.text_source.column = "content";
    table.index = std::make_unique<index::Index>(static_cast<int>(kLongTermLength));
    table.doc_store = std::make_unique<storage::DocumentStore>();
    ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(BinlogEvent::CreateInsert("articles", "1", live_text, kAppliedGtid),
                                                   *table.index, *table.doc_store, table.config, config.mysql, nullptr,
                                                   nullptr, &table.bm25_stats));
  };
  const auto sync = [](server::SyncOperationManager& manager, int64_t allowance) {
    manager.SetBeforeWorkerStartHookForTest([allowance] {
      g_failing_thread = &t_thread_mark;
      FailAllocation(kLongTerms, allowance);
    });
    ASSERT_TRUE(manager.StartSync("articles"));
    ASSERT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
    g_failing_thread = nullptr;
  };

  // The control: with memory to spare the SYNC replaces the table.
  constexpr int64_t kEnough = 1000000;
  server::TableContext control;
  ASSERT_NO_FATAL_FAILURE(set_up_live_table(control));
  const std::unordered_map<std::string, server::TableContext*> control_tables = {{"articles", &control}};
  server::SyncOperationManager control_manager(control_tables, &config, nullptr);
  ASSERT_NO_FATAL_FAILURE(sync(control_manager, kEnough));
  const int64_t copies = kEnough - g_allowance.exchange(-1);
  ASSERT_EQ(control.doc_store->Size(), 2U) << control_manager.GetSyncStatus();
  EXPECT_TRUE(control.index->SearchOr(live_terms).empty());

  server::TableContext table;
  ASSERT_NO_FATAL_FAILURE(set_up_live_table(table));
  const std::vector<DocId> live_result = table.index->SearchAnd(live_terms);
  ASSERT_EQ(live_result.size(), 1U);
  const std::unordered_map<std::string, server::TableContext*> tables = {{"articles", &table}};
  server::SyncOperationManager manager(tables, &config, nullptr);

  // The new terms of the index are the last strings allocated. Only they are failed, because an earlier one may
  // belong to a hash table's slot, and a failure there leaves that table unusable.
  const auto new_terms = static_cast<int64_t>(snapshot_terms.size());
  ASSERT_GE(copies, new_terms);
  for (int64_t failures = copies - new_terms; failures < copies; ++failures) {
    SCOPED_TRACE("allocation " + std::to_string(failures));
    ASSERT_NO_FATAL_FAILURE(sync(manager, failures));
    ASSERT_EQ(g_allowance.exchange(-1), -1) << "the injected failure was not reached";
    const std::string status = manager.GetSyncStatus();
    ASSERT_NE(status.find("status=FAILED"), std::string::npos) << status;
    EXPECT_NE(status.find("bad_alloc"), std::string::npos) << status;

    EXPECT_EQ(table.index->SearchAnd(live_terms), live_result);
    EXPECT_TRUE(table.index->SearchOr(snapshot_terms).empty());
    EXPECT_EQ(table.index->TermCount(), live_terms.size());
    EXPECT_EQ(table.doc_store->Size(), 1U);
    EXPECT_EQ(table.doc_store->GetNormalizedText(live_result.front()), live_text);
    EXPECT_EQ(table.bm25_stats.doc_count.load(), 1U);
    EXPECT_EQ(table.bm25_stats.total_doc_length.load(), live_text.size());
  }
}

/**
 * @brief A discarded snapshot leaves no cached result behind when the clear of its results runs out of memory
 */
TEST(SnapshotRollbackAllocationFailureTest, ResultsCachedFromADiscardedSnapshotAreNotServed) {
  using Row = std::vector<std::optional<std::string>>;
  const std::string snapshot_gtid = "ffffffff-0000-0000-0000-000000000001:1-9";
  mygramdb::mysql::testing::FakeMysqlServer::Session session;
  session.answers = {{"gtid_mode", {Row{"ON"}}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}},
                     {"gtid_executed", {Row{snapshot_gtid}}},
                     {"SHOW BINARY LOG STATUS", {Row{snapshot_gtid}}, {"Executed_Gtid_Set"}},
                     {"FROM `app`.`articles`", {Row{"1", "new text"}, Row{"2", "more text"}}, {"id", "content"}}};

  for (const bool cancelled : {false, true}) {
    for (const SizeRange step : {kKeysToClear, kRemovedEntries}) {
      SCOPED_TRACE((cancelled ? "SYNC STOP, allocation of " : "failed hand-off, allocation of ") +
                   std::to_string(step.smallest));
      mygramdb::mysql::testing::FakeMysqlServer source({session});
      config::Config config;
      config.mysql.host = "127.0.0.1";
      config.mysql.port = source.port();
      config.mysql.user = "test";
      config.mysql.database = "app";
      config.replication.enable = true;

      server::TableContext table;
      table.name = "articles";
      table.config.name = "articles";
      table.config.database = "app";
      table.config.primary_key = "id";
      table.config.text_source.column = "content";
      table.index = std::make_unique<index::Index>(2);
      table.doc_store = std::make_unique<storage::DocumentStore>();
      ASSERT_TRUE(table.doc_store->AddDocument("old"));
      const std::unordered_map<std::string, server::TableContext*> tables = {{"articles", &table}};

      config::CacheConfig cache_config;
      cache_config.enabled = true;
      cache::CacheManager cache(cache_config, {{"articles", cache::NgramConfig{2, 1, true}}});
      server::MockBinlogReader reader;
      reader.SetGtidForTest(kAppliedGtid);
      if (!cancelled) {
        reader.SetStartErrorForTest(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError, "reader could not start"));
      }
      server::SyncOperationManager manager(tables, &config, &reader, nullptr, &cache);
      size_t rows_after_swap = 0;
      size_t cached = 0;
      reader.SetOnStart([&] {
        rows_after_swap = table.doc_store->Size();
        FillCache(cache, "articles");
        cached = CountCachedResults(cache, "articles");
        if (cancelled) {
          static_cast<void>(manager.StopSync("articles"));
        }
        g_failing_thread = &t_thread_mark;
        FailAllocation(step, 0);
      });
      ASSERT_TRUE(manager.StartSync("articles"));
      ASSERT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
      g_failing_thread = nullptr;

      const std::string status = manager.GetSyncStatus();
      ASSERT_EQ(g_allowance.exchange(-1), -1) << "the injected failure was not reached: " << status;
      ASSERT_EQ(rows_after_swap, 2U) << status;
      ASSERT_EQ(cached, kCachedResults);
      EXPECT_EQ(CountCachedResults(cache, "articles"), 0U) << status;
      EXPECT_EQ(table.doc_store->Size(), 1U);
      EXPECT_TRUE(table.doc_store->GetDocId("old").has_value());
      EXPECT_EQ(reader.GetCurrentGTID(), kAppliedGtid);
      EXPECT_FALSE(reader.IsRunning());
      EXPECT_NE(status.find("status=FAILED"), std::string::npos) << status;
    }
  }
}

/**
 * @brief Teardown of a source connection runs in destructors, so it needs no memory, with debug logging on or off
 */
class ConnectionTeardownTest : public ::testing::Test {
 protected:
  void SetUp() override {
    Connection::Config config;
    config.host = "127.0.0.1";
    config.port = source_.port();
    config.user = "test";
    connection_ = std::make_unique<Connection>(config);
    const auto connected = connection_->Connect("test");
    ASSERT_TRUE(connected) << connected.error().message();
  }

  void TearDown() override { spdlog::set_level(level_); }

  const spdlog::level::level_enum level_ = spdlog::get_level();
  mygramdb::mysql::testing::FakeMysqlServer source_{{{}}};
  std::unique_ptr<Connection> connection_;
};

TEST_F(ConnectionTeardownTest, DestroyingAConnectionNeedsNoMemory) {
  BeginMemoryGone();
  connection_.reset();
  EndMemoryGone();
}

TEST_F(ConnectionTeardownTest, DestroyingAConnectionNeedsNoMemoryAtDebugLevel) {
  spdlog::set_level(spdlog::level::debug);
  BeginMemoryGone();
  connection_.reset();
  EndMemoryGone();
}

TEST_F(ConnectionTeardownTest, ShuttingATransportDownNeedsNoMemory) {
  for (const auto level : {spdlog::level::info, spdlog::level::debug}) {
    spdlog::set_level(level);
    bool threw = false;
    BeginMemoryGone();
    try {
      connection_->ShutdownTransport();
    } catch (const std::bad_alloc&) {
      threw = true;
    }
    EndMemoryGone();
    EXPECT_FALSE(threw) << "level " << static_cast<int>(level);
  }
}

/**
 * @brief A SYNC whose worker runs out of memory outside the snapshot build is reported, and the process lives on
 */
class SyncWorkerAllocationFailureTest : public ::testing::Test {
 protected:
  void SetUp() override { UseTable("articles"); }

  void UseTable(const std::string& name) {
    table_.name = name;
    table_.config.name = "articles";
    table_.config.database = "app";
    table_.config.primary_key = "id";
    table_.config.text_source.column = "content";
    table_.index = std::make_unique<index::Index>(2);
    table_.doc_store = std::make_unique<storage::DocumentStore>();
    tables_ = {{name, &table_}};
  }

  void UseSource(const mygramdb::mysql::testing::FakeMysqlServer& source) {
    config_.mysql.host = "127.0.0.1";
    config_.mysql.port = source.port();
    config_.mysql.user = "test";
    config_.mysql.database = "app";
  }

  /// Runs a SYNC whose worker throws @p failure with no memory left, and returns SYNC STATUS.
  template <typename Failure>
  std::string StatusAfter(const Failure& failure) {
    server::SyncOperationManager manager(tables_, &config_, nullptr);
    manager.SetBeforeWorkerStartHookForTest([&failure] {
      BeginMemoryGone();
      throw failure;
    });
    EXPECT_TRUE(manager.StartSync(table_.name));
    EXPECT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
    EndMemoryGone();
    return manager.GetSyncStatus();
  }

  config::Config config_;
  server::TableContext table_;
  std::unordered_map<std::string, server::TableContext*> tables_;
};

TEST_F(SyncWorkerAllocationFailureTest, AFailureWhoseLogLineCannotBeBuiltIsReported) {
  const std::string status = StatusAfter(std::bad_alloc());
  EXPECT_NE(status.find("status=FAILED"), std::string::npos) << status;
}

TEST_F(SyncWorkerAllocationFailureTest, AFailureWhoseMessageCannotBeCopiedIsReportedAsOutOfMemory) {
  const std::string status = StatusAfter(std::runtime_error(std::string(1000, 'x')));
  EXPECT_NE(status.find("status=FAILED"), std::string::npos) << status;
  EXPECT_NE(status.find("error=\"out of memory\""), std::string::npos) << status;
}

TEST_F(SyncWorkerAllocationFailureTest, AnOutcomeThatCannotBeHandedOverDoesNotEndTheProcess) {
  mygramdb::mysql::testing::FakeMysqlServer::Session refusing;
  refusing.login_error = 1045;
  mygramdb::mysql::testing::FakeMysqlServer source({refusing});
  UseSource(source);
  server::SyncOperationManager manager(tables_, &config_, nullptr);
  std::atomic<int> outcomes{0};
  manager.SetOutcomeObserver([&outcomes](const server::SyncOutcome&) {
    ++outcomes;
    BeginMemoryGone();
    throw std::bad_alloc();
  });
  ASSERT_TRUE(manager.StartSync(table_.name));
  ASSERT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
  EndMemoryGone();
  EXPECT_EQ(outcomes.load(), 1);
}

/// The snapshot query fails after the running reader was stopped, so the worker restarts the reader.
class SyncReaderRestartAllocationFailureTest : public SyncWorkerAllocationFailureTest {
 protected:
  /// Runs a SYNC that calls @p on_start with the number of each start of the reader, and returns SYNC STATUS.
  template <typename OnStart>
  std::string StatusAfterRestart(OnStart on_start) {
    using Row = std::vector<std::optional<std::string>>;
    mygramdb::mysql::testing::FakeMysqlServer::Session session;
    session.match = "FROM `app`.`articles`";
    session.error_code = 1146;
    session.answers = {{"gtid_mode", {Row{"ON"}}},
                       {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                       {"IS_NULLABLE", {Row{"NO"}}},
                       {"gtid_executed", {Row{kAppliedGtid}}}};
    mygramdb::mysql::testing::FakeMysqlServer source({session});
    UseSource(source);
    config_.replication.enable = true;
    reader_.SetGtidForTest(kAppliedGtid);
    reader_.SetRunningForTest(true);
    reader_.SetOnStart([this, on_start] { on_start(++starts_); });
    server::SyncOperationManager manager(tables_, &config_, &reader_);
    if (cancel_after_stop_) {
      reader_.SetOnStop([this, &manager] { static_cast<void>(manager.StopSync(table_.name)); });
    }
    EXPECT_TRUE(manager.StartSync(table_.name));
    EXPECT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
    reached_ = g_allowance.exchange(-1) == -1;
    EndMemoryGone();
    EXPECT_EQ(reader_.GetCurrentGTID(), kAppliedGtid);
    return manager.GetSyncStatus();
  }

  server::MockBinlogReader reader_;
  int starts_ = 0;
  bool cancel_after_stop_ = false;  ///< Whether SYNC STOP arrives once the reader was stopped for the snapshot
  bool reached_ = false;            ///< Whether an allocation the test planned to fail was made
};

TEST_F(SyncReaderRestartAllocationFailureTest, AReaderWithoutTheMemoryToRestartIsReported) {
  const std::string status = StatusAfterRestart([](int /*start*/) {
    BeginMemoryGone();
    throw std::bad_alloc();
  });
  EXPECT_GE(starts_, 1) << status;
  EXPECT_FALSE(reader_.IsRunning());
  EXPECT_NE(status.find("status=FAILED"), std::string::npos) << status;
  EXPECT_NE(status.find("error=\"out of memory\" replication=FAILED"), std::string::npos) << status;
}

/// Every copy of the failure's message fails in turn. None of them keeps the reader stopped.
TEST_F(SyncReaderRestartAllocationFailureTest, AMessageThatCannotBeCopiedDoesNotKeepTheReaderStopped) {
  constexpr size_t kMessageLength = 20000;
  const std::runtime_error failure(std::string(kMessageLength, 'x'));
  constexpr int64_t kMaxCopies = 100;
  int64_t copies = 0;
  for (reached_ = true; reached_ && copies < kMaxCopies; ++copies) {
    SCOPED_TRACE("copy " + std::to_string(copies));
    starts_ = 0;
    const std::string status = StatusAfterRestart([&failure, copies](int start) {
      if (start == 1) {
        g_failing_thread = &t_thread_mark;
        FailAllocation(StringOfLength(kMessageLength), copies);
        throw failure;
      }
    });
    EXPECT_EQ(starts_, 2);
    EXPECT_TRUE(reader_.IsRunning());
    EXPECT_NE(status.find("status=FAILED"), std::string::npos);
    EXPECT_EQ(status.find("replication=FAILED"), std::string::npos);
  }
  EXPECT_LT(copies, kMaxCopies);
  // At least the message, its copy for SYNC STATUS and the one for the outcome.
  EXPECT_GT(copies, 3);
}

/// Every copy of the table's name fails in turn. The SYNC is refused, or it runs and reports its outcome.
TEST_F(SyncWorkerAllocationFailureTest, NoCopyOfTheTableNameEndsTheProcess) {
  mygramdb::mysql::testing::FakeMysqlServer::Session refusing;
  refusing.login_error = 1045;
  mygramdb::mysql::testing::FakeMysqlServer source({refusing});
  UseSource(source);
  constexpr size_t kNameLength = 30000;
  UseTable(std::string(kNameLength, 'n'));
  constexpr int64_t kMaxCopies = 200;
  int refused = 0;
  int ran = 0;
  int64_t copies = 0;
  for (bool reached = true; reached && copies < kMaxCopies; ++copies) {
    SCOPED_TRACE("copy " + std::to_string(copies));
    server::SyncOperationManager manager(tables_, &config_, nullptr);
    std::atomic<int> outcomes{0};
    manager.SetOutcomeObserver([&outcomes](const server::SyncOutcome&) { ++outcomes; });
    bool started = false;
    FailAllocation(StringOfLength(kNameLength), copies);
    try {
      started = manager.StartSync(table_.name).has_value();
    } catch (const std::bad_alloc&) {
      // Refused.
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (started && outcomes == 0 && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    reached = g_allowance.exchange(-1) == -1;
    EXPECT_EQ(outcomes.load(), started ? 1 : 0);
    EXPECT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
    EXPECT_FALSE(manager.IsAnySyncing());
    ++(started ? ran : refused);
  }
  EXPECT_LT(copies, kMaxCopies);
  EXPECT_GT(refused, 0);
  EXPECT_GT(ran, 1);
}

/// Every copy of the table's name that the worker makes fails in turn, up to the end of a snapshot that is refused.
TEST_F(SyncWorkerAllocationFailureTest, NoLoaderStaysRegisteredAfterItsSync) {
  using Row = std::vector<std::optional<std::string>>;
  mygramdb::mysql::testing::FakeMysqlServer::Session session;
  session.match = "FROM `app`.`articles`";
  session.error_code = 1146;
  session.answers = {{"gtid_mode", {Row{"ON"}}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}},
                     {"gtid_executed", {Row{kAppliedGtid}}}};
  mygramdb::mysql::testing::FakeMysqlServer source({session});
  UseSource(source);
  constexpr size_t kNameLength = 30000;
  UseTable(std::string(kNameLength, 'n'));
  constexpr int64_t kMaxCopies = 200;
  int64_t copies = 0;
  int loads = 0;
  for (bool reached = true; reached && copies < kMaxCopies; ++copies) {
    SCOPED_TRACE("copy " + std::to_string(copies));
    server::SyncOperationManager manager(tables_, &config_, nullptr);
    manager.SetBeforeWorkerStartHookForTest([copies] {
      g_failing_thread = &t_thread_mark;
      FailAllocation(StringOfLength(kNameLength), copies);
    });
    ASSERT_TRUE(manager.StartSync(table_.name));
    ASSERT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
    reached = g_allowance.exchange(-1) == -1;
    EndMemoryGone();
    const std::string status = manager.GetSyncStatus();
    EXPECT_NE(status.find("status=FAILED"), std::string::npos);
    loads += status.find("refused by the test") != std::string::npos ? 1 : 0;
    // A loader left behind here is a destroyed one, and the manager's shutdown would use it.
    ASSERT_EQ(manager.ActiveLoaderCountForTest(), 0U);
  }
  EXPECT_LT(copies, kMaxCopies);
  EXPECT_GT(copies, 1);
  EXPECT_GT(loads, 0);
}

using SyncWorkerAllocationFailureDeathTest = SyncWorkerAllocationFailureTest;

TEST_F(SyncWorkerAllocationFailureDeathTest, ASwapThatCannotBeUndoneEndsTheProcess) {
  const auto sync_with_a_rollback_that_throws = [this] {
    using Row = std::vector<std::optional<std::string>>;
    const std::string snapshot_gtid = "ffffffff-0000-0000-0000-000000000001:1-9";
    mygramdb::mysql::testing::FakeMysqlServer::Session session;
    session.answers = {{"gtid_mode", {Row{"ON"}}},
                       {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                       {"IS_NULLABLE", {Row{"NO"}}},
                       {"gtid_executed", {Row{snapshot_gtid}}},
                       {"SHOW BINARY LOG STATUS", {Row{snapshot_gtid}}, {"Executed_Gtid_Set"}},
                       {"FROM `app`.`articles`", {Row{"1", "new text"}}, {"id", "content"}}};
    mygramdb::mysql::testing::FakeMysqlServer source({session});
    UseSource(source);
    config_.replication.enable = true;
    server::MockBinlogReader reader;
    reader.SetGtidForTest(kAppliedGtid);
    reader.SetStartErrorForTest(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError, "reader could not start"));
    // The reader was not running, so the only stops are those of the rollback.
    reader.SetOnStop([] { throw std::bad_alloc(); });
    server::SyncOperationManager manager(tables_, &config_, &reader);
    static_cast<void>(manager.StartSync(table_.name));
    static_cast<void>(manager.WaitForCompletion(/*timeout_sec=*/20));
    std::fputs(manager.GetSyncStatus().c_str(), stderr);
    std::_Exit(0);
  };
  EXPECT_EXIT(sync_with_a_rollback_that_throws(), ::testing::KilledBySignal(SIGABRT), "");
}

/// Every string that holds the table's name fails in turn from the reader's restart on: the lines that report the
/// outcome among them. The outcome stays as published, and the reader is neither moved nor started again.
class SyncPublishedOutcomeTest : public SyncReaderRestartAllocationFailureTest {
 protected:
  void ExpectOutcomeKept(const std::string& status_field) {
    constexpr size_t kNameLength = 30000;
    UseTable(std::string(kNameLength, 'n'));
    constexpr int64_t kMaxCopies = 200;
    int64_t copies = 0;
    for (reached_ = true; reached_ && copies < kMaxCopies; ++copies) {
      SCOPED_TRACE("string " + std::to_string(copies));
      starts_ = 0;
      reader_.ResetTestFlags();
      const std::string status = StatusAfterRestart([copies](int start) {
        if (start == 1) {
          g_failing_thread = &t_thread_mark;
          FailAllocation(StringOfLength(kNameLength), copies);
        }
      });
      const std::string shown = status.substr(std::min(status.find(" status="), status.size()));
      EXPECT_NE(shown.find(status_field), std::string::npos) << shown;
      EXPECT_EQ(shown.find("replication=FAILED"), std::string::npos) << shown;
      EXPECT_EQ(starts_, 1);
      EXPECT_TRUE(reader_.IsRunning());
      const auto calls = reader_.GetCallLog();
      EXPECT_EQ(std::count(calls.begin(), calls.end(), "SetCurrentGTID"), 1);
    }
    EXPECT_LT(copies, kMaxCopies);
    EXPECT_GT(copies, 2);
  }
};

TEST_F(SyncPublishedOutcomeTest, AFailureKeepsItsError) {
  ExpectOutcomeKept("refused by the test");
}

TEST_F(SyncPublishedOutcomeTest, ACancellationStaysCancelled) {
  cancel_after_stop_ = true;
  ExpectOutcomeKept("status=CANCELLED");
}

/// A reader that was not running before the SYNC, and refuses to go back to its position.
TEST_F(SyncWorkerAllocationFailureTest, APositionThatCannotBeRestoredIsReported) {
  class StuckReader : public server::MockBinlogReader {
   public:
    void SetCurrentGTID(const std::string& gtid) override {
      if (moved_) {
        throw std::runtime_error("position refused");
      }
      moved_ = true;
      MockBinlogReader::SetCurrentGTID(gtid);
    }

   private:
    bool moved_ = false;
  };
  using Row = std::vector<std::optional<std::string>>;
  const std::string snapshot_gtid = "ffffffff-0000-0000-0000-000000000001:1-9";
  mygramdb::mysql::testing::FakeMysqlServer::Session session;
  session.answers = {{"gtid_mode", {Row{"ON"}}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}},
                     {"gtid_executed", {Row{snapshot_gtid}}},
                     {"SHOW BINARY LOG STATUS", {Row{snapshot_gtid}}, {"Executed_Gtid_Set"}},
                     {"FROM `app`.`articles`", {Row{"1", "new text"}}, {"id", "content"}}};
  mygramdb::mysql::testing::FakeMysqlServer source({session});
  UseSource(source);
  config_.replication.enable = true;
  StuckReader reader;
  reader.SetGtidForTest(kAppliedGtid);
  reader.SetStartErrorForTest(
      mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError, "reader could not start"));
  server::SyncOperationManager manager(tables_, &config_, &reader);
  ASSERT_TRUE(manager.StartSync(table_.name));
  ASSERT_TRUE(manager.WaitForCompletion(/*timeout_sec=*/20));
  const std::string status = manager.GetSyncStatus();
  EXPECT_EQ(table_.doc_store->Size(), 0U) << "the discarded snapshot is served";
  EXPECT_NE(status.find("status=FAILED"), std::string::npos) << status;
  EXPECT_NE(status.find("replication=FAILED"), std::string::npos) << status;
  EXPECT_NE(status.find("restart failed: position refused"), std::string::npos) << status;
}

/**
 * @brief Stopping the SYNC workers needs no memory: every worker is interrupted and joined
 */
class SyncShutdownAllocationFailureTest : public SyncWorkerAllocationFailureTest {
 protected:
  void SetUp() override {
    SyncWorkerAllocationFailureTest::SetUp();
    manager_ = std::make_unique<server::SyncOperationManager>(tables_, &config_, nullptr);
  }

  void TearDown() override {
    EndMemoryGone();
    spdlog::set_level(level_);
  }

  /// A worker that has published its result and is still on its way out.
  void InstallFinishingWorker() {
    manager_->InstallSyncThreadForTest(table_.name, std::thread([this] {
                                         std::this_thread::sleep_for(std::chrono::milliseconds(100));
                                         worker_ended_ = true;
                                       }));
    manager_->ClearSyncingTableForTest(table_.name);
  }

  const spdlog::level::level_enum level_ = spdlog::get_level();
  std::atomic<bool> worker_ended_{false};
  std::unique_ptr<server::SyncOperationManager> manager_;
};

TEST_F(SyncShutdownAllocationFailureTest, WaitingJoinsTheWorker) {
  InstallFinishingWorker();
  BeginMemoryGone();
  const bool completed = manager_->WaitForCompletion(/*timeout_sec=*/20);
  EndMemoryGone();
  EXPECT_TRUE(completed);
  EXPECT_TRUE(worker_ended_);
}

TEST_F(SyncShutdownAllocationFailureTest, WaitingWithoutADeadlineJoinsTheWorker) {
  InstallFinishingWorker();
  BeginMemoryGone();
  manager_->WaitForCompletion();
  EndMemoryGone();
  EXPECT_TRUE(worker_ended_);
}

TEST_F(SyncShutdownAllocationFailureTest, DestroyingTheManagerJoinsTheWorker) {
  InstallFinishingWorker();
  BeginMemoryGone();
  manager_.reset();
  EndMemoryGone();
  EXPECT_TRUE(worker_ended_);
}

TEST_F(SyncShutdownAllocationFailureTest, DestroyingTheManagerJoinsTheWorkerAtDebugLevel) {
  spdlog::set_level(spdlog::level::debug);
  InstallFinishingWorker();
  BeginMemoryGone();
  manager_.reset();
  EndMemoryGone();
  EXPECT_TRUE(worker_ended_);
}

TEST_F(SyncShutdownAllocationFailureTest, AWaitThatTimesOutSaysSo) {
  manager_->InstallSyncThreadForTest(table_.name, std::thread([] {}));
  BeginMemoryGone();
  const bool completed = manager_->WaitForCompletion(/*timeout_sec=*/0);
  EndMemoryGone();
  EXPECT_FALSE(completed);
  manager_->ClearSyncingTableForTest(table_.name);
}

/// The source stops answering while the worker connects, so only the interrupt ends the SYNC.
TEST_F(SyncShutdownAllocationFailureTest, AShutdownInterruptsTheWorker) {
  mygramdb::mysql::testing::FakeMysqlServer::Session silent;
  silent.unanswered = "sql_mode";
  mygramdb::mysql::testing::FakeMysqlServer source({silent});
  UseSource(source);
  ASSERT_TRUE(manager_->StartSync(table_.name));
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  const auto waits_for_the_source = [&source] {
    const auto statements = source.statements();
    return !statements.empty() && statements.back().find("sql_mode") != std::string::npos;
  };
  while (!waits_for_the_source() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_TRUE(waits_for_the_source());
  BeginMemoryGone();
  manager_->RequestShutdown();
  EndMemoryGone();
  EXPECT_TRUE(manager_->WaitForCompletion(/*timeout_sec=*/20));
  const std::string status = manager_->GetSyncStatus();
  EXPECT_NE(status.find("status=CANCELLED"), std::string::npos) << status;
}

/**
 * @brief A reader thread that has no memory left stops replication, not the process
 */
class ReaderThreadAllocationFailureTest : public BinlogReaderFixture {
 protected:
  void TearDown() override {
    EndMemoryGone();
    ReaderAccess::ShouldStop(*reader_) = false;
    BinlogReaderFixture::TearDown();
  }

  template <typename ThreadBody>
  static void RunWithMemoryGone(ThreadBody body) {
    std::thread thread([&body] {
      BeginMemoryGone();
      body();
    });
    thread.join();
    EndMemoryGone();
  }

  void ExpectStoppedOutOfMemory() {
    EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load());
    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
    EXPECT_EQ(reader_->GetLastError(), "out of memory");
  }
};

TEST_F(ReaderThreadAllocationFailureTest, TheWorkerStartsAndEndsWithoutItsLogLines) {
  ReaderAccess::ShouldStop(*reader_) = true;
  RunWithMemoryGone([this] { ReaderAccess::WorkerThreadFunc(*reader_); });
  EXPECT_EQ(reader_->GetLastError(), "");
}

TEST_F(ReaderThreadAllocationFailureTest, TheReaderStartsAndEndsWithoutItsLogLines) {
  ReaderAccess::CurrentGtid(*reader_).clear();
  ReaderAccess::ShouldStop(*reader_) = true;
  RunWithMemoryGone([this] { ReaderAccess::ReaderThreadFunc(*reader_); });
  EXPECT_EQ(reader_->GetLastError(), "");
}

TEST_F(ReaderThreadAllocationFailureTest, AReaderThatCannotCopyItsPositionStops) {
  ReaderAccess::CurrentGtid(*reader_) = kAppliedGtid;
  RunWithMemoryGone([this] { ReaderAccess::ReaderThreadFunc(*reader_); });
  ExpectStoppedOutOfMemory();
}

/// The worker's loop throws @p failure, after its first line was logged, and @p arm runs just before.
class WorkerFailureAllocationTest : public ReaderThreadAllocationFailureTest {
 protected:
  template <typename Failure, typename Arm>
  void RunWorkerThatThrows(const Failure& failure, Arm arm) {
    server::TableContext broken;
    broken.name = "broken";
    broken.config = table_config_;
    broken.config.name = "broken";
    ReaderAccess::TableContexts(*reader_)["broken"] = &broken;
    reader_->SetAfterProcessingFailurePublishedHookForTest([&failure, arm] {
      arm();
      throw failure;
    });
    auto event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1));
    event->table_name = "broken";
    {
      std::lock_guard<std::mutex> lock(ReaderAccess::QueueMutex(*reader_));
      ReaderAccess::EventQueue(*reader_).push(std::move(event));
    }
    std::thread worker([this] { ReaderAccess::WorkerThreadFunc(*reader_); });
    worker.join();
    EndMemoryGone();
    reader_->SetAfterProcessingFailurePublishedHookForTest({});
    ReaderAccess::TableContexts(*reader_).erase("broken");
  }
};

TEST_F(WorkerFailureAllocationTest, AWorkerThatCannotReportItsFailureStops) {
  RunWorkerThatThrows(std::bad_alloc(), [] { BeginMemoryGone(); });
  ExpectStoppedOutOfMemory();
}

/// Every copy of the failure's message fails in turn. The worker stops, and its error is stored.
TEST_F(WorkerFailureAllocationTest, AMessageThatCannotBeCopiedStillStopsTheWorker) {
  constexpr size_t kMessageLength = 20000;
  const std::runtime_error failure(std::string(kMessageLength, 'x'));
  // The error's text is longer than the message by the words before it.
  constexpr SizeRange kTexts = {kMessageLength, 3 * kMessageLength};
  constexpr int64_t kMaxCopies = 100;
  int64_t copies = 0;
  for (bool reached = true; reached && copies < kMaxCopies; ++copies) {
    SCOPED_TRACE("copy " + std::to_string(copies));
    ReaderAccess::ShouldStop(*reader_) = false;
    ReaderAccess::SetLastError(*reader_, mygram::utils::Error{});
    RunWorkerThatThrows(failure, [kTexts, copies] { FailAllocation(kTexts, copies); });
    reached = g_allowance.exchange(-1) == -1;
    EXPECT_TRUE(ReaderAccess::ShouldStop(*reader_).load());
    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
    EXPECT_FALSE(reader_->GetLastError().empty());
  }
  EXPECT_LT(copies, kMaxCopies);
  EXPECT_GT(copies, 2);
}

/**
 * @brief Stopping a started reader needs no memory: both threads end and are joined
 */
class ReaderStopAllocationFailureTest : public BinlogReaderFixture {
 protected:
  void SetUp() override {
    BinlogReaderFixture::SetUp();
    source_ = std::make_unique<mygramdb::mysql::testing::FakeMysqlServer>(
        std::vector{mygramdb::mysql::testing::ReplicationSourceSession()});
    connection_config_.host = "127.0.0.1";
    connection_config_.port = source_->port();
    connection_config_.user = "test";
    connection_config_.database = "app";
    started_connection_ = std::make_unique<Connection>(connection_config_);
    ASSERT_TRUE(started_connection_->Connect("test"));
    table_config_.database = "app";
    table_config_.required_filters.clear();
    table_config_.filters.clear();
    reader_config_.start_gtid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5";
    reader_ = std::make_unique<BinlogReader>(*started_connection_, index_, doc_store_, table_config_,
                                             config::MysqlConfig{}, reader_config_);
    const auto started = reader_->Start();
    ASSERT_TRUE(started) << started.error().message();
  }

  void TearDown() override {
    EndMemoryGone();
    BinlogReaderFixture::TearDown();
  }

  std::unique_ptr<mygramdb::mysql::testing::FakeMysqlServer> source_;
  std::unique_ptr<Connection> started_connection_;
};

TEST_F(ReaderStopAllocationFailureTest, StoppingAReaderNeedsNoMemory) {
  bool threw = false;
  BeginMemoryGone();
  try {
    reader_->Stop();
  } catch (const std::bad_alloc&) {
    threw = true;
  }
  EndMemoryGone();
  EXPECT_FALSE(threw);
  EXPECT_FALSE(reader_->IsRunning());
}

TEST_F(ReaderStopAllocationFailureTest, DestroyingAReaderNeedsNoMemory) {
  BeginMemoryGone();
  reader_.reset();
  EndMemoryGone();
}

/// Memory runs out for Start() while it waits for the stream to open: all it still builds is its log line.
TEST_F(ReaderStopAllocationFailureTest, AStreamThatOpenedIsKeptWithoutItsLogLine) {
  reader_->Stop();
  const char* const starting_thread = &t_thread_mark;
  bool waiting = false;
  bool line_written = false;
  auto& sinks = spdlog::default_logger()->sinks();
  sinks.push_back(std::make_shared<spdlog::sinks::callback_sink_mt>([&](const spdlog::details::log_msg& line) {
    const std::string_view text(line.payload.data(), line.payload.size());
    if (text.find("binlog_replication_start") != std::string_view::npos) {
      waiting = true;
      g_failing_thread = starting_thread;
      g_memory_stays_exhausted = true;
    }
    line_written = line_written || text.find("binlog_reader_started") != std::string_view::npos;
  }));
  const auto started = reader_->Start();
  EndMemoryGone();
  const bool running = reader_->IsRunning();
  reader_->Stop();
  sinks.pop_back();
  EXPECT_TRUE(waiting);
  EXPECT_FALSE(line_written);
  EXPECT_TRUE(started);
  EXPECT_TRUE(running);
}

/// SYNC puts a reader back to its position after a failure that may have been for memory.
TEST_F(BinlogReaderFixture, APositionIsSetWithoutItsLogLine) {
  const std::string position = "ffffffff-0000-0000-0000-000000000001:1-5";
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-9");
  bool threw = false;
  BeginMemoryGone();
  try {
    reader_->SetCurrentGTID(position);
  } catch (const std::bad_alloc&) {
    threw = true;
  }
  EndMemoryGone();
  EXPECT_FALSE(threw);
  EXPECT_EQ(reader_->GetCurrentGTID(), position);
}

}  // namespace

#endif  // USE_MYSQL
