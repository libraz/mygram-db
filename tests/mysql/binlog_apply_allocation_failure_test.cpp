/**
 * @file binlog_apply_allocation_failure_test.cpp
 * @brief Applying a row while memory runs out stops replication, not the process
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <new>

#include "binlog_test_fixtures.h"

namespace {

/// Long enough that no other allocation on the apply path has this size.
constexpr size_t kFilterValueLength = 40000;
constexpr size_t kPrimaryKeyLength = 50000;
constexpr size_t kAllocationSlack = 64;

/// Only allocations of this size range count.
std::atomic<size_t> g_smallest_failing{0};
std::atomic<size_t> g_largest_failing{0};
/// Size of the first allocation since it was last zero.
std::atomic<size_t> g_first_size{0};
/// Counted allocations still allowed before exactly one fails; negative never fails.
std::atomic<int64_t> g_allowance{-1};
/// Whether every allocation of any size fails once the counted one did.
std::atomic<bool> g_memory_stays_exhausted{false};

struct SizeRange {
  size_t smallest;
  size_t largest;
};

/// A string's allocation: its terminator, and the rounding a library may add.
constexpr SizeRange StringOfLength(size_t length) {
  return {length + 1, length + kAllocationSlack};
}

void FailAllocation(SizeRange sizes, int64_t allowance) {
  g_smallest_failing = sizes.smallest;
  g_largest_failing = sizes.largest;
  g_allowance = allowance;
}

bool ShouldFail(size_t size) noexcept {
  size_t unset = 0;
  g_first_size.compare_exchange_strong(unset, size);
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
  void* ptr = ShouldFail(size) ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (ptr == nullptr) {
    throw std::bad_alloc();
  }
  return ptr;
}

void operator delete(void* ptr) noexcept {
  std::free(ptr);
}

void operator delete(void* ptr, size_t) noexcept {
  std::free(ptr);
}

#ifdef USE_MYSQL

#include <algorithm>
#include <chrono>
#include <csignal>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "index/posting_list.h"
#include "mysql/binlog_event_processor.h"

using namespace binlog_test;

namespace {

constexpr const char* kAppliedGtid = "ffffffff-0000-0000-0000-000000000001:1";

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
    reader_->should_stop_ = false;
    {
      std::lock_guard<std::mutex> lock(reader_->queue_mutex_);
      reader_->event_queue_.push(std::move(event));
    }
    const uint64_t processed_before = reader_->processed_events_.load();
    std::thread worker([this]() { reader_->WorkerThreadFunc(); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!reader_->should_stop_.load() && reader_->processed_events_.load() == processed_before &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const bool stopped = reader_->should_stop_.exchange(true);
    reader_->WakeQueueWaiters();
    worker.join();
    reader_->should_stop_ = false;
    return stopped;
  }
};

/**
 * @brief A key change copies the row's filters for the delete and the insert it
 *        becomes. Either copy failing stops replication before the row changes.
 */
TEST_F(BinlogApplyAllocationFailureTest, AKeyChangeWhoseFiltersCannotBeCopiedStopsReplication) {
  reader_->current_gtid_ = kAppliedGtid;
  ASSERT_FALSE(WorkerStopsOn(std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1, "before text"))));
  ASSERT_TRUE(doc_store_.GetDocId("1").has_value());

  for (const int64_t copies_before_failure : {0, 1}) {
    SCOPED_TRACE(copies_before_failure);
    auto event = MakeKeyChange();
    FailAllocation(StringOfLength(kFilterValueLength), copies_before_failure);
    EXPECT_TRUE(WorkerStopsOn(std::move(event)));
    ASSERT_EQ(g_allowance.load(), -1) << "the injected failure was not reached";

    EXPECT_EQ(reader_->GetLastErrorCode(), mygram::utils::ErrorCode::kMySQLBinlogError);
    EXPECT_EQ(reader_->current_gtid_, kAppliedGtid);
    EXPECT_TRUE(doc_store_.GetDocId("1").has_value());
    EXPECT_FALSE(doc_store_.GetDocId("2").has_value());
  }

  // Nothing was half applied, so the same event applies once memory is back.
  EXPECT_FALSE(WorkerStopsOn(MakeKeyChange()));
  EXPECT_FALSE(doc_store_.GetDocId("1").has_value());
  EXPECT_TRUE(doc_store_.GetDocId("2").has_value());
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
    ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "neighbour", 1, kNeighbourText)));
  }

  /// Exactly what the index allocates for a term it has not seen. A wider range
  /// would also hit hash tables, which cannot be destroyed after a failed growth.
  static SizeRange NewPostingList() {
    g_first_size = 0;
    const auto posting = std::make_shared<index::PostingList>();
    const size_t size = g_first_size.load();
    return {size, size};
  }

  bool Apply(const BinlogEvent& event) {
    try {
      return BinlogEventProcessor::ProcessEvent(event, index_, doc_store_, table_config_, config::MysqlConfig{},
                                                nullptr, nullptr, &stats_);
    } catch (const std::bad_alloc&) {
      return false;
    }
  }

  static std::vector<std::string> Bigrams(const std::string& text) {
    std::vector<std::string> bigrams;
    for (size_t i = 0; i + 1 < text.size(); ++i) {
      bigrams.push_back(text.substr(i, 2));
    }
    return bigrams;
  }

  TableState Observe(const std::string& primary_key) {
    TableState state{};
    for (const std::string& key : {primary_key, std::string("neighbour")}) {
      if (const auto doc_id = doc_store_.GetDocId(key)) {
        state.stored_texts[key] = doc_store_.GetNormalizedText(*doc_id);
      }
    }
    for (const char* text : {kNeighbourText, kOldText, kNewText}) {
      for (const std::string& term : Bigrams(text)) {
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

  /// Apply @p event with one allocation of @p sizes failing and none succeeding after it.
  void ApplyWithMemoryGone(SizeRange sizes, const BinlogEvent& event) {
    g_memory_stays_exhausted = true;
    FailAllocation(sizes, 0);
    static_cast<void>(Apply(event));
  }

  server::BM25Stats stats_;
};

TEST_F(BinlogApplyReplayTest, ACleanApplyIsStoredSearchableAndCounted) {
  ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kNewText)));
  const TableState state = Observe("1");
  EXPECT_EQ(state.stored_texts.at("1"), kNewText);
  for (const std::string& term : Bigrams(kNewText)) {
    EXPECT_EQ(state.postings.at(term), std::vector<std::string>{"1"}) << term;
  }
  EXPECT_EQ(state.counted_documents, 2U);
  EXPECT_EQ(state.counted_length, std::string(kNeighbourText).size() + std::string(kNewText).size());
}

TEST_F(BinlogApplyReplayTest, AnInsertCutShortInTheIndexIsUndoneAndReplays) {
  CutShortEverywhere(NewPostingList(), MakeEvent(BinlogEventType::INSERT, "1", 1, kNewText), [] {});
}

TEST_F(BinlogApplyReplayTest, AnInsertCutShortInTheStoreIsUndoneAndReplays) {
  const std::string primary_key(kPrimaryKeyLength, 'k');
  CutShortEverywhere(StringOfLength(kPrimaryKeyLength), MakeEvent(BinlogEventType::INSERT, primary_key, 1, kNewText),
                     [] {});
}

TEST_F(BinlogApplyReplayTest, AnUpdateCutShortInTheIndexIsUndoneAndReplays) {
  CutShortEverywhere(NewPostingList(), MakeEvent(BinlogEventType::UPDATE, "1", 1, kNewText),
                     [this] { ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kOldText))); });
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

/**
 * @brief Postings of a text the store never kept cannot be put back: after the
 *        failure the row is stored but found by neither text, until the replay.
 */
TEST_F(BinlogApplyReplayTest, AnUpdateOfARowWithoutStoredTextIsNotFoundUntilTheReplay) {
  doc_store_.SetStoreTexts(false);
  ASSERT_TRUE(BinlogEventProcessor::ProcessEvent(MakeEvent(BinlogEventType::INSERT, "1", 1, kOldText), index_,
                                                 doc_store_, table_config_, config::MysqlConfig{}, nullptr, nullptr,
                                                 nullptr));
  doc_store_.SetStoreTexts(true);
  const BinlogEvent update = MakeEvent(BinlogEventType::UPDATE, "1", 1, kNewText);

  FailAllocation(NewPostingList(), 1);
  EXPECT_FALSE(Apply(update));
  ASSERT_EQ(g_allowance.load(), -1) << "the injected failure was not reached";
  EXPECT_TRUE(doc_store_.GetDocId("1").has_value());
  EXPECT_TRUE(index_.SearchOr(Bigrams(kOldText)).empty());
  EXPECT_TRUE(index_.SearchOr(Bigrams(kNewText)).empty());
  EXPECT_EQ(stats_.doc_count.load(), 1U);

  EXPECT_TRUE(Apply(update));
  const TableState replayed = Observe("1");
  EXPECT_EQ(replayed.stored_texts.at("1"), kNewText);
  EXPECT_EQ(index_.SearchAnd(Bigrams(kNewText)), std::vector<DocId>{*doc_store_.GetDocId("1")});
  EXPECT_EQ(replayed.counted_documents, 2U);
}

using BinlogApplyReplayDeathTest = BinlogApplyReplayTest;

TEST_F(BinlogApplyReplayDeathTest, AnUndoThatFailsEndsTheProcess) {
  const auto aborts = ::testing::KilledBySignal(SIGABRT);
  const std::string primary_key(kPrimaryKeyLength, 'k');
  ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, "1", 1, kOldText)));
  ASSERT_TRUE(Apply(MakeEvent(BinlogEventType::INSERT, primary_key, 1, kOldText)));
  const SizeRange posting_list = NewPostingList();
  const BinlogEvent insert = MakeEvent(BinlogEventType::INSERT, "2", 1, kNewText);
  const BinlogEvent update = MakeEvent(BinlogEventType::UPDATE, "1", 1, kNewText);
  const BinlogEvent remove = MakeEvent(BinlogEventType::DELETE, primary_key, 1, kOldText);
  EXPECT_EXIT(ApplyWithMemoryGone(posting_list, insert), aborts, "");
  EXPECT_EXIT(ApplyWithMemoryGone(posting_list, update), aborts, "");
  EXPECT_EXIT(ApplyWithMemoryGone(StringOfLength(kPrimaryKeyLength), remove), aborts, "");
}

}  // namespace

#endif  // USE_MYSQL
