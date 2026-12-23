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
constexpr size_t kAllocationSlack = 64;

/// Filter-value allocations still allowed before exactly one fails; negative never fails.
std::atomic<int64_t> g_filter_value_allowance{-1};

bool ShouldFail(size_t size) noexcept {
  if (size <= kFilterValueLength || size > kFilterValueLength + kAllocationSlack) {
    return false;
  }
  return g_filter_value_allowance.load() >= 0 && g_filter_value_allowance.fetch_sub(1) == 0;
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

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

using namespace binlog_test;

namespace {

constexpr const char* kAppliedGtid = "ffffffff-0000-0000-0000-000000000001:1";

class BinlogApplyAllocationFailureTest : public BinlogReaderFixture {
 protected:
  void TearDown() override {
    g_filter_value_allowance = -1;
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
    g_filter_value_allowance = copies_before_failure;
    EXPECT_TRUE(WorkerStopsOn(std::move(event)));
    ASSERT_EQ(g_filter_value_allowance.load(), -1) << "the injected failure was not reached";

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

}  // namespace

#endif  // USE_MYSQL
