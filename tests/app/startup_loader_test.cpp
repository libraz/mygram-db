/**
 * @file startup_loader_test.cpp
 * @brief Startup loader: retry budget, backoff, ownership of outcomes and phase reporting
 */

#include "app/startup_loader.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace mygramdb::app {
namespace {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;
using server::InitialLoadPhase;
using server::SyncOrigin;
using server::SyncOutcome;
using server::SyncOutcomeKind;
using Ms = std::chrono::milliseconds;

constexpr const char* kT1 = "db.t1";
constexpr const char* kT2 = "db.t2";

/// One scripted reaction of the fake start_sync.
struct Step {
  bool refuse = false;
  ErrorCode code = ErrorCode::kSuccess;
  SyncOutcomeKind kind = SyncOutcomeKind::kCompleted;
  bool sent = false;
};

Step Refuse(ErrorCode code) {
  return Step{true, code, SyncOutcomeKind::kFailed, false};
}
Step Done() {
  return Step{false, ErrorCode::kSuccess, SyncOutcomeKind::kCompleted, true};
}
Step Fail(ErrorCode code, bool sent) {
  return Step{false, code, SyncOutcomeKind::kFailed, sent};
}
Step Cancel(SyncOutcomeKind kind) {
  return Step{false, ErrorCode::kSuccess, kind, true};
}

/// Poll @p done every 5 ms until it holds or @p timeout passes; returns its last value.
template <typename Pred>
bool PollUntil(Pred done, std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!done() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(Ms(5));
  }
  return done();
}

std::vector<Ms> Secs(const std::vector<int>& seconds) {
  std::vector<Ms> out;
  for (int s : seconds) {
    out.emplace_back(s * 1000);
  }
  return out;
}

/// Scripted fakes plus the loader under test.
class Harness {
 public:
  ~Harness() {
    for (auto& t : threads_) {
      t.join();
    }
    loader.reset();
  }

  void Script(const std::string& table, std::vector<Step> steps) {
    std::lock_guard<std::mutex> lock(mu);
    for (auto& s : steps) {
      script[table].push_back(s);
    }
  }
  void Repeat(const std::string& table, int n, const Step& step) {
    std::lock_guard<std::mutex> lock(mu);
    for (int i = 0; i < n; ++i) {
      script[table].push_back(step);
    }
  }

  void Init(const std::string& table) {
    std::lock_guard<std::mutex> lock(mu);
    initialized.insert(table);
  }
  bool IsInit(const std::string& table) {
    std::lock_guard<std::mutex> lock(mu);
    return initialized.count(table) > 0;
  }
  int Calls(const std::string& table) {
    std::lock_guard<std::mutex> lock(mu);
    int n = 0;
    for (const auto& c : calls) {
      n += (c == table) ? 1 : 0;
    }
    return n;
  }
  std::vector<Ms> Waits() {
    std::lock_guard<std::mutex> lock(mu);
    return waits;
  }

  /// Deliver an operator-origin outcome to the loader.
  void OperatorOutcome(const std::string& table, SyncOutcomeKind kind, ErrorCode code, bool sent) {
    SyncOutcome o;
    o.table = table;
    o.origin = SyncOrigin::kOperator;
    o.kind = kind;
    o.code = code;
    o.snapshot_query_sent = sent;
    loader->OnSyncOutcome(o);
  }

  /// Deliver a loader-origin outcome the loader did not ask for.
  void OwnOutcome(const std::string& table, SyncOutcomeKind kind, ErrorCode code) {
    SyncOutcome o;
    o.table = table;
    o.origin = SyncOrigin::kStartupLoader;
    o.kind = kind;
    o.code = code;
    loader->OnSyncOutcome(o);
  }

  void Make(std::vector<std::string> tables, bool real_wait = false) {
    StartupLoaderDeps deps;
    deps.start_sync = [this](const std::string& table) { return StartSync(table); };
    deps.is_table_initialized = [this](const std::string& table) { return IsInit(table); };
    deps.restore_dump = restore_dump;
    if (!real_wait) {
      deps.wait = [this](Ms d) { return Wait(d); };
    }
    loader = std::make_unique<StartupLoader>(std::move(tables), std::move(deps));
  }

  void Run(std::vector<std::string> tables) {
    Make(std::move(tables));
    loader->Start();
    loader->Join();
  }

  std::mutex mu;
  std::map<std::string, std::deque<Step>> script;
  std::vector<std::string> calls;
  std::set<std::string> initialized;
  std::vector<Ms> waits;
  std::vector<InitialLoadPhase> wait_phases;
  std::vector<InitialLoadPhase> start_phases;
  int wait_false_at = -1;
  bool async_delivery = false;
  std::function<bool(const std::function<bool()>& cancelled)> restore_dump;
  std::function<void()> on_wait;
  std::function<void(const std::string&)> on_start;
  std::atomic<int> started_calls{0};
  std::unique_ptr<StartupLoader> loader;

 private:
  mygram::utils::Expected<void, mygram::utils::Error> StartSync(const std::string& table) {
    Step step;
    {
      std::lock_guard<std::mutex> lock(mu);
      calls.push_back(table);
      auto& q = script[table];
      if (q.empty()) {
        ADD_FAILURE() << "unscripted start_sync for " << table;
        return MakeUnexpected(MakeError(ErrorCode::kServerShuttingDown, "unscripted"));
      }
      step = q.front();
      q.pop_front();
    }
    started_calls.fetch_add(1);
    const InitialLoadPhase phase = loader->Phase();
    {
      std::lock_guard<std::mutex> lock(mu);
      start_phases.push_back(phase);
    }
    if (on_start) {
      on_start(table);
    }
    if (step.refuse) {
      return MakeUnexpected(MakeError(step.code, "refused"));
    }
    SyncOutcome o;
    o.table = table;
    o.origin = SyncOrigin::kStartupLoader;
    o.kind = step.kind;
    o.code = step.code;
    o.message = "scripted";
    o.snapshot_query_sent = step.sent;
    if (step.kind == SyncOutcomeKind::kCompleted) {
      Init(table);
    }
    if (async_delivery) {
      threads_.emplace_back([this, o] {
        std::this_thread::sleep_for(Ms(30));
        loader->OnSyncOutcome(o);
      });
    } else {
      loader->OnSyncOutcome(o);
    }
    return {};
  }

  bool Wait(Ms d) {
    size_t idx = 0;
    {
      std::lock_guard<std::mutex> lock(mu);
      idx = waits.size();
      waits.push_back(d);
    }
    const InitialLoadPhase phase = loader->Phase();
    {
      std::lock_guard<std::mutex> lock(mu);
      wait_phases.push_back(phase);
    }
    if (on_wait) {
      on_wait();
    }
    return !(wait_false_at >= 0 && idx == static_cast<size_t>(wait_false_at));
  }

  std::vector<std::thread> threads_;
};

// ---------------------------------------------------------------------------
// Free functions
// ---------------------------------------------------------------------------

TEST(StartupLoader, BackoffDoublesFromFiveSecondsAndCapsAtThreeHundred) {
  const std::vector<Ms> expected = Secs({5, 10, 20, 40, 80, 160, 300, 300});
  for (int n = 1; n <= 8; ++n) {
    EXPECT_EQ(StartupLoadBackoff(n), expected[static_cast<size_t>(n - 1)]) << "n=" << n;
  }
  EXPECT_EQ(StartupLoadBackoff(30), Ms(300000));
  EXPECT_EQ(StartupLoadBackoff(100), Ms(300000));
}

TEST(StartupLoader, RetryableFailureCodesAreTransientSourceErrorsAndSyncBusy) {
  for (auto code : {ErrorCode::kMySQLConnectionFailed, ErrorCode::kMySQLDisconnected, ErrorCode::kMySQLTimeout,
                    ErrorCode::kSyncAlreadyInProgress}) {
    EXPECT_TRUE(IsRetryableLoadFailure(code)) << static_cast<int>(code);
  }
  for (auto code : {ErrorCode::kMySQLQueryFailed, ErrorCode::kMySQLAuthFailed, ErrorCode::kMySQLBinlogError,
                    ErrorCode::kStorageSnapshotBuildFailed, ErrorCode::kInternalError, ErrorCode::kSyncTableNotFound,
                    ErrorCode::kSyncMemoryCritical, ErrorCode::kSyncThreadCreationFailed,
                    ErrorCode::kServerShuttingDown, ErrorCode::kSuccess}) {
    EXPECT_FALSE(IsRetryableLoadFailure(code)) << static_cast<int>(code);
  }
}

// ---------------------------------------------------------------------------
// Pairwise rows: (outcome, rows_read, prior_costly_failures, tables, shutdown_during_wait)
// ---------------------------------------------------------------------------

enum class Outcome { kTransient, kPermanent, kCompleted, kRefusedBusy, kOpCancelled };

struct Row {
  const char* name;
  Outcome outcome;
  bool rows_read;
  int prior_costly;
  int tables;
  bool shutdown_during_wait;
  std::vector<int> waits_s;
  int calls1;
  int calls2;
  bool init1;
  bool init2;
  int needs_operator;  // -1: not checked, 0: must not be kNeedsOperator, 1: must be kNeedsOperator
};

TEST(StartupLoader, PairwiseOutcomeRows) {
  const std::vector<Row> rows = {
      {"transient_zero_4_2_true", Outcome::kTransient, false, 4, 2, true, {5, 10, 20, 40, 80}, 5, 0, false, false, -1},
      {"permanent_some_0_2_false", Outcome::kPermanent, true, 0, 2, false, {}, 1, 1, false, true, 1},
      {"completed_some_4_1_false", Outcome::kCompleted, true, 4, 1, false, {5, 10, 20, 40}, 5, 0, true, false, 0},
      {"busy_zero_0_1_true", Outcome::kRefusedBusy, false, 0, 1, true, {1}, 1, 0, false, false, -1},
      {"transient_some_0_2_true", Outcome::kTransient, true, 0, 2, true, {5}, 1, 0, false, false, -1},
      {"completed_some_0_2_false", Outcome::kCompleted, true, 0, 2, false, {}, 1, 1, true, true, 0},
      {"transient_some_4_1_true", Outcome::kTransient, true, 4, 1, true, {5, 10, 20, 40}, 5, 0, false, false, 1},
      {"busy_zero_4_2_false", Outcome::kRefusedBusy, false, 4, 2, false, {5, 10, 20, 40, 1}, 6, 1, true, true, 0},
      {"opcancel_some_0_2_false", Outcome::kOpCancelled, true, 0, 2, false, {}, 1, 1, false, true, 1},
      {"opcancel_zero_0_1_false", Outcome::kOpCancelled, false, 0, 1, false, {}, 1, 0, false, false, 1},
      {"opcancel_zero_4_1_false", Outcome::kOpCancelled, false, 4, 1, false, {5, 10, 20, 40}, 5, 0, false, false, 1},
      {"transient_zero_0_1_false", Outcome::kTransient, false, 0, 1, false, {5}, 2, 0, true, false, 0},
      {"permanent_zero_4_1_false", Outcome::kPermanent, false, 4, 1, false, {5, 10, 20, 40}, 5, 0, false, false, 1},
  };

  for (const auto& row : rows) {
    SCOPED_TRACE(row.name);
    Harness h;
    h.Repeat(kT1, row.prior_costly, Fail(ErrorCode::kMySQLConnectionFailed, true));
    switch (row.outcome) {
      case Outcome::kTransient:
        h.Script(kT1, {Fail(ErrorCode::kMySQLConnectionFailed, row.rows_read)});
        break;
      case Outcome::kPermanent:
        h.Script(kT1, {Fail(ErrorCode::kMySQLBinlogError, row.rows_read)});
        break;
      case Outcome::kCompleted:
        h.Script(kT1, {Done()});
        break;
      case Outcome::kRefusedBusy:
        h.Script(kT1, {Refuse(ErrorCode::kSyncAlreadyInProgress)});
        break;
      case Outcome::kOpCancelled:
        h.Script(kT1, {Cancel(SyncOutcomeKind::kCancelledByOperator)});
        break;
    }
    h.Script(kT1, {Done()});  // reached only when the row retries
    h.Script(kT2, {Done()});
    if (row.shutdown_during_wait) {
      h.wait_false_at = row.prior_costly;
    }

    std::vector<std::string> tables = {kT1};
    if (row.tables == 2) {
      tables.emplace_back(kT2);
    }
    h.Run(tables);

    EXPECT_EQ(h.Waits(), Secs(row.waits_s));
    EXPECT_EQ(h.Calls(kT1), row.calls1);
    EXPECT_EQ(h.Calls(kT2), row.calls2);
    EXPECT_EQ(h.IsInit(kT1), row.init1);
    if (row.tables == 2) {
      EXPECT_EQ(h.IsInit(kT2), row.init2);
    }
    if (row.needs_operator == 1) {
      EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
    } else if (row.needs_operator == 0) {
      EXPECT_NE(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
    }
  }
}

// ---------------------------------------------------------------------------
// Budget and backoff
// ---------------------------------------------------------------------------

TEST(StartupLoader, FourthCostlyFailureStillRetries) {
  Harness h;
  h.Repeat(kT1, 4, Fail(ErrorCode::kMySQLTimeout, true));
  h.Script(kT1, {Done()});
  h.Run({kT1});
  EXPECT_EQ(h.Waits(), Secs({5, 10, 20, 40}));
  EXPECT_EQ(h.Calls(kT1), 5);
  EXPECT_TRUE(h.IsInit(kT1));
}

TEST(StartupLoader, FifthCostlyFailureAbandonsWithoutWaiting) {
  Harness h;
  h.Repeat(kT1, 5, Fail(ErrorCode::kMySQLTimeout, true));
  h.Script(kT1, {Done()});
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Waits(), Secs({5, 10, 20, 40}));
  EXPECT_EQ(h.Calls(kT1), 5);
  EXPECT_FALSE(h.IsInit(kT1));
  EXPECT_TRUE(h.IsInit(kT2));
  EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, FailuresBeforeTheSnapshotQueryDoNotConsumeBudgetAndBackoffCaps) {
  Harness h;
  h.Repeat(kT1, 12, Fail(ErrorCode::kMySQLConnectionFailed, false));
  h.Script(kT1, {Done()});
  h.Run({kT1});
  EXPECT_EQ(h.Waits(), Secs({5, 10, 20, 40, 80, 160, 300, 300, 300, 300, 300, 300}));
  EXPECT_EQ(h.Calls(kT1), 13);
  EXPECT_TRUE(h.IsInit(kT1));
}

TEST(StartupLoader, RetryWaitsReportRetryWaitPhase) {
  Harness h;
  h.Repeat(kT1, 3, Fail(ErrorCode::kMySQLDisconnected, false));
  h.Script(kT1, {Done()});
  h.Run({kT1});
  ASSERT_EQ(h.wait_phases.size(), 3U);
  for (auto phase : h.wait_phases) {
    EXPECT_EQ(phase, InitialLoadPhase::kRetryWait);
  }
}

TEST(StartupLoader, FailedOutcomeWithSyncBusyCodeRetriesWhenQuerySentNotYet) {
  Harness h;
  h.Repeat(kT1, 2, Fail(ErrorCode::kSyncAlreadyInProgress, false));
  h.Script(kT1, {Done()});
  h.Run({kT1});
  EXPECT_EQ(h.Waits(), Secs({5, 10}));
  EXPECT_TRUE(h.IsInit(kT1));
}

TEST(StartupLoader, FailedOutcomeWithSyncBusyCodeConsumesBudgetWhenQuerySent) {
  Harness h;
  h.Repeat(kT1, 5, Fail(ErrorCode::kSyncAlreadyInProgress, true));
  h.Script(kT1, {Done()});
  h.Run({kT1});
  EXPECT_EQ(h.Waits(), Secs({5, 10, 20, 40}));
  EXPECT_EQ(h.Calls(kT1), 5);
  EXPECT_FALSE(h.IsInit(kT1));
  EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, NonRetryableFailureCodesAbandonImmediately) {
  for (auto code : {ErrorCode::kMySQLQueryFailed, ErrorCode::kMySQLBinlogError, ErrorCode::kStorageSnapshotBuildFailed,
                    ErrorCode::kInternalError}) {
    SCOPED_TRACE(static_cast<int>(code));
    Harness h;
    h.Script(kT1, {Fail(code, false), Done()});
    h.Script(kT2, {Done()});
    h.Run({kT1, kT2});
    EXPECT_TRUE(h.Waits().empty());
    EXPECT_EQ(h.Calls(kT1), 1);
    EXPECT_TRUE(h.IsInit(kT2));
    EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
  }
}

TEST(StartupLoader, CompletionResetsBackoffAndBudgetForTheNextTable) {
  Harness h;
  h.Repeat(kT1, 4, Fail(ErrorCode::kMySQLConnectionFailed, true));
  h.Script(kT1, {Done()});
  h.Repeat(kT2, 4, Fail(ErrorCode::kMySQLConnectionFailed, true));
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Waits(), Secs({5, 10, 20, 40, 5, 10, 20, 40}));
  EXPECT_TRUE(h.IsInit(kT1));
  EXPECT_TRUE(h.IsInit(kT2));
  EXPECT_NE(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

// ---------------------------------------------------------------------------
// Refusals and terminal outcomes
// ---------------------------------------------------------------------------

TEST(StartupLoader, BusyRefusalRetriesEverySecondWithoutChangingPhaseOrBudget) {
  Harness h;
  h.Repeat(kT1, 10, Refuse(ErrorCode::kSyncAlreadyInProgress));
  h.Script(kT1, {Done()});
  h.Run({kT1});
  EXPECT_EQ(h.Waits(), std::vector<Ms>(10, Ms(1000)));
  EXPECT_TRUE(h.IsInit(kT1));
  for (auto phase : h.wait_phases) {
    EXPECT_EQ(phase, InitialLoadPhase::kInProgress);
  }
}

TEST(StartupLoader, ResourceRefusalsWaitFiveSecondsInRetryWaitAndKeepBudget) {
  for (auto code : {ErrorCode::kSyncMemoryCritical, ErrorCode::kSyncThreadCreationFailed}) {
    SCOPED_TRACE(static_cast<int>(code));
    Harness h;
    h.Repeat(kT1, 6, Refuse(code));
    h.Script(kT1, {Done()});
    h.Run({kT1});
    EXPECT_EQ(h.Waits(), std::vector<Ms>(6, Ms(5000)));
    EXPECT_TRUE(h.IsInit(kT1));
    for (auto phase : h.wait_phases) {
      EXPECT_EQ(phase, InitialLoadPhase::kRetryWait);
    }
  }
}

TEST(StartupLoader, ResourceRefusalsDoNotRefundCostlyFailures) {
  Harness h;
  h.Repeat(kT1, 4, Fail(ErrorCode::kMySQLConnectionFailed, true));
  h.Script(kT1, {Refuse(ErrorCode::kSyncMemoryCritical), Refuse(ErrorCode::kSyncThreadCreationFailed),
                 Fail(ErrorCode::kMySQLConnectionFailed, true), Done()});
  h.Run({kT1});
  EXPECT_FALSE(h.IsInit(kT1));
  EXPECT_EQ(h.Calls(kT1), 7);
  EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, ResourceRefusalsDoNotConsumeBudget) {
  Harness h;
  h.Repeat(kT1, 4, Fail(ErrorCode::kMySQLConnectionFailed, true));
  h.Script(kT1, {Refuse(ErrorCode::kSyncMemoryCritical), Refuse(ErrorCode::kSyncThreadCreationFailed), Done()});
  h.Run({kT1});
  EXPECT_TRUE(h.IsInit(kT1));
  EXPECT_EQ(h.Waits(), Secs({5, 10, 20, 40, 5, 5}));
}

TEST(StartupLoader, PhaseFollowsTheTableTheLoaderIsOn) {
  Harness h;
  h.Script(kT1, {Refuse(ErrorCode::kSyncMemoryCritical), Refuse(ErrorCode::kSyncTableNotFound)});
  h.Script(kT2, {Refuse(ErrorCode::kSyncAlreadyInProgress), Done()});
  // An operator fills the abandoned table, so the phase is the loader's own again.
  h.on_start = [&h](const std::string& table) {
    if (table == kT2) {
      h.Init(kT1);
    }
  };
  h.Run({kT1, kT2});
  ASSERT_EQ(h.wait_phases.size(), 2U);
  EXPECT_EQ(h.wait_phases[0], InitialLoadPhase::kRetryWait);
  EXPECT_EQ(h.wait_phases[1], InitialLoadPhase::kInProgress);
}

TEST(StartupLoader, ShuttingDownRefusalEndsTheLoader) {
  Harness h;
  h.Script(kT1, {Refuse(ErrorCode::kServerShuttingDown)});
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Calls(kT1), 1);
  EXPECT_EQ(h.Calls(kT2), 0);
  EXPECT_TRUE(h.Waits().empty());
}

TEST(StartupLoader, TableNotFoundRefusalAbandonsTheTable) {
  Harness h;
  h.Script(kT1, {Refuse(ErrorCode::kSyncTableNotFound), Done()});
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Calls(kT1), 1);
  EXPECT_TRUE(h.Waits().empty());
  EXPECT_TRUE(h.IsInit(kT2));
  EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, ShutdownCancellationEndsTheLoader) {
  Harness h;
  h.Script(kT1, {Cancel(SyncOutcomeKind::kCancelledByShutdown)});
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Calls(kT2), 0);
  EXPECT_TRUE(h.Waits().empty());
  EXPECT_FALSE(h.IsInit(kT1));
}

TEST(StartupLoader, StopDuringBackoffEndsWithoutFurtherAttempts) {
  Harness h;
  h.Repeat(kT1, 3, Fail(ErrorCode::kMySQLConnectionFailed, false));
  h.Script(kT1, {Done()});
  h.Script(kT2, {Done()});
  h.wait_false_at = 1;
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Waits(), Secs({5, 10}));
  EXPECT_EQ(h.Calls(kT1), 2);
  EXPECT_EQ(h.Calls(kT2), 0);
}

// ---------------------------------------------------------------------------
// Skipping, ordering and ownership of outcomes
// ---------------------------------------------------------------------------

TEST(StartupLoader, InitializedTablesAreSkipped) {
  Harness h;
  h.Init(kT1);
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Calls(kT1), 0);
  EXPECT_EQ(h.Calls(kT2), 1);
}

TEST(StartupLoader, TablesAreLoadedInConfiguredOrder) {
  Harness h;
  h.Script(kT1, {Done()});
  h.Script(kT2, {Done()});
  h.Run({kT2, kT1});
  ASSERT_EQ(h.calls.size(), 2U);
  EXPECT_EQ(h.calls[0], kT2);
  EXPECT_EQ(h.calls[1], kT1);
}

TEST(StartupLoader, TableInitializedByOperatorDuringBackoffIsNotStartedAgain) {
  Harness h;
  h.Script(kT1, {Fail(ErrorCode::kMySQLConnectionFailed, false), Done()});
  h.Script(kT2, {Done()});
  h.on_wait = [&h]() {
    h.Init(kT1);
    h.OperatorOutcome(kT1, SyncOutcomeKind::kCompleted, ErrorCode::kSuccess, true);
  };
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Calls(kT1), 1);
  EXPECT_EQ(h.Calls(kT2), 1);
  EXPECT_TRUE(h.IsInit(kT2));
}

TEST(StartupLoader, OperatorOutcomesDuringBackoffNeverChangeBudgetBackoffOrAbandonment) {
  struct Case {
    SyncOutcomeKind kind;
    ErrorCode code;
  };
  const Case cases[] = {{SyncOutcomeKind::kFailed, ErrorCode::kMySQLConnectionFailed},
                        {SyncOutcomeKind::kFailed, ErrorCode::kMySQLBinlogError},
                        {SyncOutcomeKind::kCancelledByOperator, ErrorCode::kSuccess}};
  for (const auto& c : cases) {
    SCOPED_TRACE(static_cast<int>(c.kind));
    Harness h;
    h.Script(kT1,
             {Fail(ErrorCode::kMySQLConnectionFailed, true), Fail(ErrorCode::kMySQLConnectionFailed, true), Done()});
    h.on_wait = [&h, c]() {
      for (int i = 0; i < 10; ++i) {
        h.OperatorOutcome(kT1, c.kind, c.code, true);
      }
    };
    h.Run({kT1});
    EXPECT_EQ(h.Waits(), Secs({5, 10}));
    EXPECT_EQ(h.Calls(kT1), 3);
    EXPECT_TRUE(h.IsInit(kT1));
    for (auto phase : h.wait_phases) {
      EXPECT_EQ(phase, InitialLoadPhase::kRetryWait);
    }
  }
}

TEST(StartupLoader, OperatorOutcomeBeforeOwnOutcomeIsIgnored) {
  Harness h;
  h.Script(kT1, {Done()});
  h.Script(kT2, {Done()});
  h.on_start = [&h](const std::string& table) {
    if (table == kT1) {
      h.OperatorOutcome(kT1, SyncOutcomeKind::kFailed, ErrorCode::kMySQLBinlogError, true);
      h.OperatorOutcome(kT1, SyncOutcomeKind::kCancelledByOperator, ErrorCode::kSuccess, true);
    }
  };
  h.Run({kT1, kT2});
  EXPECT_TRUE(h.IsInit(kT1));
  EXPECT_TRUE(h.IsInit(kT2));
  EXPECT_TRUE(h.Waits().empty());
  EXPECT_NE(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, OwnOutcomeDeliveredBeforeStartSyncReturnsIsNotLost) {
  // Default fake behaviour: the outcome is delivered inside start_sync.
  Harness h;
  h.Script(kT1, {Fail(ErrorCode::kMySQLConnectionFailed, false), Done()});
  h.Run({kT1});
  EXPECT_EQ(h.Waits(), Secs({5}));
  EXPECT_TRUE(h.IsInit(kT1));
}

TEST(StartupLoader, OwnOutcomeDeliveredAfterStartSyncReturnsIsAwaited) {
  Harness h;
  h.async_delivery = true;
  h.Script(kT1, {Fail(ErrorCode::kMySQLConnectionFailed, false), Done()});
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(h.Waits(), Secs({5}));
  EXPECT_TRUE(h.IsInit(kT1));
  EXPECT_TRUE(h.IsInit(kT2));
}

// ---------------------------------------------------------------------------
// Phase
// ---------------------------------------------------------------------------

TEST(StartupLoader, PhaseIsNotStartedBeforeStartAndWithoutTables) {
  Harness h;
  h.Make({kT1});
  EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNotStarted);

  Harness empty;
  empty.Make({});
  EXPECT_EQ(empty.loader->Phase(), InitialLoadPhase::kNotStarted);
  empty.loader->Start();
  empty.loader->Join();
  EXPECT_EQ(empty.loader->Phase(), InitialLoadPhase::kNotStarted);
  EXPECT_EQ(empty.started_calls.load(), 0);
}

TEST(StartupLoader, PhaseIsInProgressWhileTheLoadRuns) {
  Harness h;
  h.Script(kT1, {Done()});
  h.Run({kT1});
  ASSERT_EQ(h.start_phases.size(), 1U);
  EXPECT_EQ(h.start_phases[0], InitialLoadPhase::kInProgress);
}

TEST(StartupLoader, DumpRestoreRunsBeforeTheFirstTableAndHasItsOwnPhase) {
  Harness h;
  InitialLoadPhase during = InitialLoadPhase::kNotStarted;
  int calls_before = -1;
  h.restore_dump = [&](const std::function<bool()>& cancelled) {
    during = h.loader->Phase();
    calls_before = h.started_calls.load();
    EXPECT_FALSE(cancelled());
    h.Init(kT1);
    return true;
  };
  h.Script(kT2, {Done()});
  h.Run({kT1, kT2});
  EXPECT_EQ(during, InitialLoadPhase::kRestoringDump);
  EXPECT_EQ(calls_before, 0);
  EXPECT_EQ(h.calls, (std::vector<std::string>{kT2})) << "only the table the dump left empty is loaded";
  EXPECT_EQ(h.start_phases[0], InitialLoadPhase::kInProgress);
}

TEST(StartupLoader, CancelledDumpRestoreLoadsNothingFromTheSource) {
  Harness h;
  h.restore_dump = [](const std::function<bool()>&) { return false; };
  h.Run({kT1});
  EXPECT_TRUE(h.calls.empty());
}

TEST(StartupLoader, RequestStopReachesARunningDumpRestore) {
  Harness h;
  std::atomic<bool> restoring{false};
  h.restore_dump = [&](const std::function<bool()>& cancelled) {
    restoring = true;
    return !PollUntil(cancelled, std::chrono::seconds(10));
  };
  h.Make({kT1});
  h.loader->Start();
  ASSERT_TRUE(PollUntil([&] { return restoring.load(); }, std::chrono::seconds(10)));
  h.loader->RequestStop();
  h.loader->Join();
  EXPECT_TRUE(h.calls.empty());
}

TEST(StartupLoader, NeedsOperatorOutranksRetryWait) {
  Harness h;
  h.Script(kT1, {Fail(ErrorCode::kMySQLBinlogError, false)});
  h.Script(kT2, {Fail(ErrorCode::kMySQLConnectionFailed, false), Done()});
  h.Run({kT1, kT2});
  ASSERT_EQ(h.wait_phases.size(), 1U);
  EXPECT_EQ(h.wait_phases[0], InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, AbandonedTableInitializedLaterLeavesNeedsOperator) {
  Harness h;
  h.Script(kT1, {Fail(ErrorCode::kMySQLBinlogError, false)});
  h.Script(kT2, {Fail(ErrorCode::kMySQLConnectionFailed, false), Done()});
  InitialLoadPhase after_init = InitialLoadPhase::kNotStarted;
  h.on_wait = [&]() {
    h.Init(kT1);
    h.OperatorOutcome(kT1, SyncOutcomeKind::kCompleted, ErrorCode::kSuccess, true);
    after_init = h.loader->Phase();
  };
  h.Run({kT1, kT2});
  ASSERT_EQ(h.wait_phases.size(), 1U);
  EXPECT_EQ(h.wait_phases[0], InitialLoadPhase::kNeedsOperator);
  EXPECT_EQ(after_init, InitialLoadPhase::kRetryWait);
  EXPECT_NE(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

TEST(StartupLoader, OutcomeBeforeStartHasNoEffect) {
  Harness h;
  h.Script(kT1, {Done()});
  h.Make({kT1});
  h.OperatorOutcome(kT1, SyncOutcomeKind::kFailed, ErrorCode::kMySQLBinlogError, true);
  h.OwnOutcome(kT1, SyncOutcomeKind::kFailed, ErrorCode::kMySQLBinlogError);
  EXPECT_EQ(h.loader->Phase(), InitialLoadPhase::kNotStarted);

  h.loader->Start();
  h.loader->Join();
  EXPECT_TRUE(h.IsInit(kT1));
  EXPECT_NE(h.loader->Phase(), InitialLoadPhase::kNeedsOperator);
}

TEST(StartupLoader, OutcomeAfterJoinHasNoEffect) {
  Harness h;
  h.Script(kT1, {Done()});
  h.Run({kT1});
  const InitialLoadPhase before = h.loader->Phase();
  h.OperatorOutcome(kT1, SyncOutcomeKind::kFailed, ErrorCode::kMySQLBinlogError, true);
  h.OwnOutcome(kT1, SyncOutcomeKind::kFailed, ErrorCode::kMySQLBinlogError);
  EXPECT_EQ(h.loader->Phase(), before);
  EXPECT_EQ(h.Calls(kT1), 1);
}

TEST(StartupLoader, OperatorInitializationDuringARealBackoffWakesTheLoader) {
  // The operator outcome lands mid-check, so the check sees the pre-mark state.
  std::mutex mu;
  std::condition_variable cv;
  bool first_attempt_done = false;
  bool operator_delivered = false;
  bool t1_initialized = false;
  bool t2_started = false;
  std::unique_ptr<StartupLoader> loader;

  const auto operator_outcome = [](const std::string& table) {
    SyncOutcome o;
    o.table = table;
    o.origin = SyncOrigin::kOperator;
    o.kind = SyncOutcomeKind::kCompleted;
    return o;
  };

  StartupLoaderDeps deps;
  deps.start_sync = [&](const std::string& table) -> mygram::utils::Expected<void, mygram::utils::Error> {
    SyncOutcome own;
    own.table = table;
    own.origin = SyncOrigin::kStartupLoader;
    if (table == kT1) {
      own.kind = SyncOutcomeKind::kFailed;
      own.code = ErrorCode::kMySQLConnectionFailed;
    } else {
      own.kind = SyncOutcomeKind::kCompleted;
    }
    loader->OnSyncOutcome(own);
    {
      std::lock_guard<std::mutex> lock(mu);
      (table == kT1 ? first_attempt_done : t2_started) = true;
    }
    cv.notify_all();
    return {};
  };
  deps.is_table_initialized = [&](const std::string& table) {
    std::unique_lock<std::mutex> lock(mu);
    if (table != kT1) {
      return false;
    }
    if (operator_delivered && !t1_initialized) {
      t1_initialized = true;
      lock.unlock();
      loader->OnSyncOutcome(operator_outcome(kT1));
      return false;
    }
    return t1_initialized;
  };
  loader = std::make_unique<StartupLoader>(std::vector<std::string>{kT1, kT2}, std::move(deps));
  loader->Start();

  std::unique_lock<std::mutex> lock(mu);
  ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return first_attempt_done; }));
  operator_delivered = true;
  lock.unlock();
  loader->OnSyncOutcome(operator_outcome(kT2));

  lock.lock();
  // The first backoff is 5 s; a lost wake-up sleeps through all of it.
  EXPECT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] { return t2_started; }));
  lock.unlock();
  loader->RequestStop();
  loader->Join();
}

TEST(StartupLoader, RequestStopInterruptsARealBackoffWait) {
  Harness h;
  h.Script(kT1, {Fail(ErrorCode::kMySQLConnectionFailed, false), Done()});
  h.Make({kT1}, /*real_wait=*/true);
  h.loader->Start();

  ASSERT_TRUE(PollUntil([&h] { return h.loader->Phase() == InitialLoadPhase::kRetryWait; }, std::chrono::seconds(5)));

  const auto begin = std::chrono::steady_clock::now();
  h.loader->RequestStop();
  h.loader->Join();
  EXPECT_LT(std::chrono::steady_clock::now() - begin, std::chrono::seconds(2));
  EXPECT_EQ(h.Calls(kT1), 1);
  EXPECT_FALSE(h.IsInit(kT1));
}

TEST(StartupLoader, RequestStopInterruptsAWaitForTheOwnOutcome) {
  // Accepted, but the outcome never arrives.
  StartupLoaderDeps deps;
  std::atomic<bool> accepted{false};
  deps.start_sync = [&accepted](const std::string&) -> mygram::utils::Expected<void, mygram::utils::Error> {
    accepted = true;
    return {};
  };
  deps.is_table_initialized = [](const std::string&) { return false; };
  StartupLoader loader({kT1}, std::move(deps));
  loader.Start();

  ASSERT_TRUE(PollUntil([&accepted] { return accepted.load(); }, std::chrono::seconds(5)));

  const auto begin = std::chrono::steady_clock::now();
  loader.RequestStop();
  loader.Join();
  EXPECT_LT(std::chrono::steady_clock::now() - begin, std::chrono::seconds(2));
}

}  // namespace
}  // namespace mygramdb::app
