/**
 * @file sync_operation_manager_test.cpp
 * @brief Unit tests for SyncOperationManager helper APIs (non-deadlock paths)
 */

#ifdef USE_MYSQL

#include "server/sync_operation_manager.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "client/protocol_detection.h"
#include "config/config.h"
#include "config/runtime_variable_manager.h"
#include "index/index.h"
#include "mysql/fake_mysql_server.h"
#include "server/operation_coordinator.h"
#include "server/server_types.h"
#include "storage/document_store.h"
#include "support/network_test_utils.h"

namespace mygramdb::server {
namespace {

class SyncOperationManagerApiTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto ctx = std::make_unique<TableContext>();
    ctx->name = "users";
    ctx->config.name = "users";
    ctx->config.primary_key = "id";
    ctx->config.ngram_size = 2;
    ctx->config.kanji_ngram_size = 1;
    ctx->index = std::make_unique<index::Index>(2, 1);
    ctx->doc_store = std::make_unique<storage::DocumentStore>();

    table_ptrs_["users"] = ctx.get();
    table_owners_["users"] = std::move(ctx);

    config_ = std::make_unique<config::Config>();
    config_->replication.server_id = 123;
    config_->mysql.host = "localhost";
    config_->mysql.port = 3306;
    config_->mysql.user = "test";
    config_->mysql.password = "test";
    config_->mysql.database = "testdb";

    manager_ = std::make_unique<SyncOperationManager>(table_ptrs_, config_.get(), nullptr);
  }

  void TearDown() override {
    manager_.reset();
    table_ptrs_.clear();
    table_owners_.clear();
  }

  std::unordered_map<std::string, TableContext*> table_ptrs_;
  std::unordered_map<std::string, std::unique_ptr<TableContext>> table_owners_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<SyncOperationManager> manager_;
};

// CheckNoSyncInProgress should return success when no syncs are active.
TEST_F(SyncOperationManagerApiTest, CheckNoSyncReturnsOkWhenIdle) {
  auto result = manager_->CheckNoSyncInProgress("save dump");
  EXPECT_TRUE(result.has_value());
}

// StartSync claims operation_coordinator_'s kSync token (Step 1) before it
// publishes the table into syncing_tables_ (Step 3). CheckNoSyncInProgress
// must see the conflict from the token alone, not just from syncing_tables_,
// or a caller landing in that window gets past this check and only fails
// later with the generic OperationCoordinator busy error instead of
// kSyncAlreadyInProgress.
TEST_F(SyncOperationManagerApiTest, CheckNoSyncInProgressSeesCoordinatorTokenBeforeSyncingTablesPublish) {
  auto token = manager_->GetOperationCoordinator().Acquire(LongOperation::kSync, "start SYNC", "users");
  ASSERT_TRUE(token);

  std::vector<std::string> syncing_tables;
  ASSERT_FALSE(manager_->GetSyncingTablesIfAny(syncing_tables))
      << "the token is held directly here, bypassing StartSync's syncing_tables_ insert";

  auto result = manager_->CheckNoSyncInProgress("save dump");
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kSyncAlreadyInProgress);
  EXPECT_NE(result.error().message().find("users"), std::string::npos);
}

// The automatic initial load retries on this code, so it must not give up on a table a snapshot delayed.
TEST_F(SyncOperationManagerApiTest, InitialLoadIsRefusedWithTheRetryableCodeWhileASnapshotRuns) {
  auto snapshot =
      manager_->GetOperationCoordinator().Acquire(LongOperation::kAutoSnapshot, "take a snapshot", "scheduled");
  ASSERT_TRUE(snapshot);
  auto refused = manager_->StartSync("users", SyncOrigin::kStartupLoader);
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().code(), mygram::utils::ErrorCode::kSyncAlreadyInProgress);
  EXPECT_EQ(refused.error().message(), "Cannot start SYNC while auto snapshot (scheduled) is in progress");
}

// GetSyncingTablesIfAny should report no tables when idle.
TEST_F(SyncOperationManagerApiTest, GetSyncingTablesIfAnyReturnsFalseWhenIdle) {
  std::vector<std::string> tables;
  EXPECT_FALSE(manager_->GetSyncingTablesIfAny(tables));
  EXPECT_TRUE(tables.empty());
}

// IsAnySyncing returns false on a fresh manager.
TEST_F(SyncOperationManagerApiTest, IsAnySyncingReturnsFalseWhenIdle) {
  EXPECT_FALSE(manager_->IsAnySyncing());
}

TEST_F(SyncOperationManagerApiTest, CurrentConfigSnapshotUsesRuntimeConfigurationWithoutMutableMysqlEndpoints) {
  auto variable_manager_result = config::RuntimeVariableManager::Create(*config_);
  ASSERT_TRUE(variable_manager_result.has_value());
  auto variable_manager = std::move(*variable_manager_result);

  manager_->SetCurrentConfigProvider(
      [variable_manager_ptr = variable_manager.get()] { return variable_manager_ptr->GetCurrentConfig(); });

  ASSERT_TRUE(variable_manager->SetVariable("logging.level", "debug").has_value());
  EXPECT_FALSE(variable_manager->SetVariable("mysql.host", "new-primary.internal").has_value());
  EXPECT_FALSE(variable_manager->SetVariable("mysql.port", "4407").has_value());

  // The startup object deliberately remains stale. A SYNC snapshot must come
  // from RuntimeVariableManager, while MySQL endpoints remain startup-only.
  EXPECT_EQ(config_->mysql.host, "localhost");
  EXPECT_EQ(config_->mysql.port, 3306);
  EXPECT_EQ(config_->logging.level, "info");

  const auto current_config = manager_->GetCurrentConfigSnapshotForTest();
  ASSERT_TRUE(current_config.has_value());
  EXPECT_EQ(current_config->mysql.host, "localhost");
  EXPECT_EQ(current_config->mysql.port, 3306);
  EXPECT_EQ(current_config->mysql.user, "test");
  EXPECT_EQ(current_config->mysql.database, "testdb");
  EXPECT_EQ(current_config->logging.level, "debug");
}

TEST_F(SyncOperationManagerApiTest, ScopedLoaderRegistrationUnregistersDuringExceptionUnwind) {
  EXPECT_EQ(manager_->ActiveLoaderCountForTest(), 0U);

  try {
    auto registration = manager_->RegisterNullLoaderScopedForTest("users");
    EXPECT_EQ(manager_->ActiveLoaderCountForTest(), 1U);
    throw std::runtime_error("injected loader failure");
  } catch (const std::runtime_error&) {
  }

  EXPECT_EQ(manager_->ActiveLoaderCountForTest(), 0U);
  manager_->RequestShutdown();
}

TEST_F(SyncOperationManagerApiTest, ActiveSyncStatusUsesClientCompletableFrame) {
  auto start_result = manager_->StartSync("users");
  ASSERT_TRUE(start_result.has_value());
  EXPECT_EQ(*start_result, "OK SYNC STARTED table=users");
  EXPECT_EQ(start_result->find("job_id"), std::string::npos);

  const std::string status = manager_->GetSyncStatus();
  EXPECT_TRUE(status.rfind("OK SYNC_STATUS\r\n", 0) == 0) << status;
  // The transport appends one CRLF to every response body.
  auto frame = client::detail::BeginResponseFrame("SYNC STATUS", /*debug_mode=*/false);
  EXPECT_TRUE(client::detail::IsResponseComplete(status + "\r\n", frame)) << status;

  manager_->RequestShutdown();
  EXPECT_TRUE(manager_->WaitForCompletion(/*timeout_sec=*/30));
}

TEST_F(SyncOperationManagerApiTest, CompletedSyncStatusKeepsItsCompletionDuration) {
  using Clock = std::chrono::steady_clock;
  const auto start = Clock::now() - std::chrono::seconds(3);
  const auto end = start + std::chrono::milliseconds(1500);
  manager_->SetTerminalSyncStateForTest("users", "COMPLETED", start, end, 7);

  const auto read_elapsed = [this]() {
    const std::string status = manager_->GetSyncStatus();
    const auto begin = status.find(" time=");
    EXPECT_NE(begin, std::string::npos) << status;
    if (begin == std::string::npos) {
      return std::string{};
    }
    const auto value_begin = begin + std::string(" time=").size();
    const auto value_end = status.find('s', value_begin);
    EXPECT_NE(value_end, std::string::npos) << status;
    return status.substr(value_begin, value_end - value_begin);
  };

  const std::string first = read_elapsed();
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  const std::string second = read_elapsed();

  EXPECT_EQ(first, "1.5");
  EXPECT_EQ(second, first);
}

TEST_F(SyncOperationManagerApiTest, RunningSyncStatusReportsRowsAndRate) {
  const auto start = std::chrono::steady_clock::now() - std::chrono::seconds(10);
  manager_->SetTerminalSyncStateForTest("users", "IN_PROGRESS", start, start, 100000);

  const std::string status = manager_->GetSyncStatus();
  const std::string prefix = "table=users status=IN_PROGRESS progress=100000 rows rate=";
  const auto begin = status.find(prefix);
  ASSERT_NE(begin, std::string::npos) << status;
  const auto rate_begin = begin + prefix.size();
  const auto rate_end = status.find(" rows/s\r\n", rate_begin);
  ASSERT_NE(rate_end, std::string::npos) << status;
  const int rate = std::stoi(status.substr(rate_begin, rate_end - rate_begin));
  EXPECT_GT(rate, 5000) << status;
  EXPECT_LE(rate, 10000) << status;
}

TEST_F(SyncOperationManagerApiTest, StopSyncSignalsCancellationWithoutJoiningWorker) {
  static constexpr auto kWorkerDuration = std::chrono::milliseconds(500);
  manager_->InstallSyncThreadForTest("users", std::thread([] { std::this_thread::sleep_for(kWorkerDuration); }));

  const auto start = std::chrono::steady_clock::now();
  const std::string response = manager_->StopSync("users");
  const auto elapsed = std::chrono::steady_clock::now() - start;

  EXPECT_NE(response.find("SYNC CANCELLATION REQUESTED table=users"), std::string::npos) << response;
  EXPECT_LT(elapsed, std::chrono::milliseconds(200))
      << "StopSync joined the worker on the request thread instead of returning after signalling";
  const std::string status = manager_->GetSyncStatus();
  EXPECT_NE(status.find("status=CANCELLING"), std::string::npos) << status;

  manager_->ClearSyncingTableForTest("users");
  EXPECT_TRUE(manager_->WaitForCompletion(/*timeout_sec=*/2));
}

/** Race eight StartSync calls while the winning worker holds the coordinator. */
TEST_F(SyncOperationManagerApiTest, ConcurrentStartSyncIsRaceFree) {
  constexpr int kThreadCount = 8;

  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  std::atomic<int> config_provider_calls{0};
  std::atomic<int> worker_starts{0};
  std::promise<void> worker_entered_promise;
  auto worker_entered = worker_entered_promise.get_future();
  std::promise<void> release_worker_promise;
  const auto release_worker = release_worker_promise.get_future().share();
  manager_->SetCurrentConfigProvider(
      [this, &config_provider_calls, &worker_starts, &worker_entered_promise, &release_worker]() {
        const int call = config_provider_calls.fetch_add(1, std::memory_order_relaxed);
        if (call == 1) {
          worker_starts.fetch_add(1, std::memory_order_relaxed);
          worker_entered_promise.set_value();
          release_worker.wait();
        }
        return *config_;
      });

  // Nothing listens here, so the released worker's connection is refused at once.
  config_->mysql.host = "127.0.0.1";
  config_->mysql.port = mygramdb::testing::FindAvailableLoopbackPort();

  std::atomic<int> success_count{0};
  std::atomic<int> already_running_count{0};
  std::mutex loser_messages_mutex;
  std::vector<std::string> loser_messages;
  std::vector<std::future<void>> futures;
  futures.reserve(kThreadCount);

  for (int i = 0; i < kThreadCount; ++i) {
    futures.push_back(std::async(std::launch::async, [this, &ready, &go, &success_count, &already_running_count,
                                                      &loser_messages_mutex, &loser_messages]() {
      ready.fetch_add(1, std::memory_order_release);
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      auto r = manager_->StartSync("users");
      if (r.has_value()) {
        success_count.fetch_add(1, std::memory_order_relaxed);
      } else if (r.error().code() == mygram::utils::ErrorCode::kSyncAlreadyInProgress) {
        already_running_count.fetch_add(1, std::memory_order_relaxed);
        std::lock_guard<std::mutex> lock(loser_messages_mutex);
        loser_messages.push_back(r.error().message());
      }
    }));
  }

  while (ready.load(std::memory_order_acquire) < kThreadCount) {
    std::this_thread::yield();
  }
  go.store(true, std::memory_order_release);

  const bool worker_held = worker_entered.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
  bool release_sent = false;
  if (!worker_held) {
    release_worker_promise.set_value();
    release_sent = true;
  }

  int completed = 0;
  for (auto& f : futures) {
    f.get();
    ++completed;
  }

  EXPECT_TRUE(worker_held) << "the winning SYNC worker did not reach the test gate";
  EXPECT_EQ(worker_starts.load(), 1);
  EXPECT_EQ(success_count.load(), 1) << "exactly one caller must start while its worker holds the slot";
  EXPECT_EQ(already_running_count.load(), kThreadCount - 1);
  EXPECT_EQ(completed, kThreadCount);
  // The parked worker holds the slot, so every loser is refused by it.
  for (const auto& message : loser_messages) {
    EXPECT_EQ(message, "Cannot start SYNC while SYNC (users) is in progress");
  }

  if (!release_sent) {
    release_worker_promise.set_value();
  }
  manager_->RequestShutdown();
  EXPECT_TRUE(manager_->WaitForCompletion(/*timeout_sec=*/30));
}

/// Two tables, so a running SYNC can be observed refusing a SYNC of another table.
class SyncOperationManagerTwoTableTest : public SyncOperationManagerApiTest {
 protected:
  void SetUp() override {
    SyncOperationManagerApiTest::SetUp();
    auto ctx = std::make_unique<TableContext>();
    ctx->name = "orders";
    ctx->config.name = "orders";
    ctx->config.primary_key = "id";
    ctx->config.ngram_size = 2;
    ctx->config.kanji_ngram_size = 1;
    ctx->index = std::make_unique<index::Index>(2, 1);
    ctx->doc_store = std::make_unique<storage::DocumentStore>();
    table_ptrs_["orders"] = ctx.get();
    table_owners_["orders"] = std::move(ctx);

    // Nothing listens here, so a released worker's connection is refused at once.
    config_->mysql.host = "127.0.0.1";
    config_->mysql.port = mygramdb::testing::FindAvailableLoopbackPort();
    manager_ = std::make_unique<SyncOperationManager>(table_ptrs_, config_.get(), nullptr);
  }
};

TEST_F(SyncOperationManagerTwoTableTest, RunningSyncRefusesSyncOfAnotherTable) {
  std::atomic<int> config_provider_calls{0};
  std::promise<void> worker_entered_promise;
  auto worker_entered = worker_entered_promise.get_future();
  std::promise<void> release_worker_promise;
  const auto release_worker = release_worker_promise.get_future().share();
  manager_->SetCurrentConfigProvider([this, &config_provider_calls, &worker_entered_promise, &release_worker]() {
    // Call 0 is StartSync's own log line; call 1 is the worker.
    if (config_provider_calls.fetch_add(1, std::memory_order_relaxed) == 1) {
      worker_entered_promise.set_value();
      release_worker.wait();
    }
    return *config_;
  });

  ASSERT_TRUE(manager_->StartSync("users").has_value());
  const bool worker_held = worker_entered.wait_for(std::chrono::seconds(2)) == std::future_status::ready;

  auto refused = manager_->StartSync("orders");
  release_worker_promise.set_value();

  EXPECT_TRUE(worker_held) << "the users SYNC worker did not reach the test gate";
  ASSERT_FALSE(refused.has_value());
  EXPECT_EQ(refused.error().code(), mygram::utils::ErrorCode::kSyncAlreadyInProgress);
  EXPECT_EQ(refused.error().message(), "Cannot start SYNC while SYNC (users) is in progress");

  manager_->RequestShutdown();
  EXPECT_TRUE(manager_->WaitForCompletion(/*timeout_sec=*/30));
}

/// Outcomes reported by the manager, with what the observer saw while being called.
class SyncOutcomeTest : public SyncOperationManagerApiTest {
 protected:
  struct Observed {
    SyncOutcome outcome;
    std::string status_during_call;
    bool table_still_syncing = true;
  };

  void SetUp() override {
    SyncOperationManagerApiTest::SetUp();
    // Nothing listens here, so the worker's connection is refused at once.
    config_->mysql.host = "127.0.0.1";
    config_->mysql.port = mygramdb::testing::FindAvailableLoopbackPort();
    config_->mysql.connect_timeout_ms = 2000;
    manager_->SetOutcomeObserver([this](const SyncOutcome& outcome) {
      Observed observed{outcome, manager_->GetSyncStatus(), manager_->GetSyncingTables().count(outcome.table) != 0};
      {
        std::lock_guard<std::mutex> lock(observed_mutex_);
        observed_.push_back(std::move(observed));
      }
      observed_cv_.notify_all();
    });
  }

  std::vector<Observed> WaitForOutcome() {
    std::unique_lock<std::mutex> lock(observed_mutex_);
    observed_cv_.wait_for(lock, std::chrono::seconds(20), [this]() { return !observed_.empty(); });
    return observed_;
  }

  std::vector<Observed> DrainAndCollect() {
    EXPECT_TRUE(manager_->WaitForCompletion(/*timeout_sec=*/20));
    std::lock_guard<std::mutex> lock(observed_mutex_);
    return observed_;
  }

  std::mutex observed_mutex_;
  std::condition_variable observed_cv_;
  std::vector<Observed> observed_;
};

TEST_F(SyncOutcomeTest, RefusedConnectionReportsOneFailureWithItsCode) {
  ASSERT_TRUE(manager_->StartSync("users", SyncOrigin::kStartupLoader));
  ASSERT_FALSE(WaitForOutcome().empty());

  const auto observed = DrainAndCollect();
  ASSERT_EQ(observed.size(), 1U);
  const auto& outcome = observed.front().outcome;
  EXPECT_EQ(outcome.table, "users");
  EXPECT_EQ(outcome.origin, SyncOrigin::kStartupLoader);
  EXPECT_EQ(outcome.kind, SyncOutcomeKind::kFailed);
  EXPECT_EQ(outcome.code, mygram::utils::ErrorCode::kMySQLConnectionFailed) << outcome.message;
  EXPECT_FALSE(outcome.snapshot_query_sent);
  EXPECT_NE(outcome.message.find("Failed to connect"), std::string::npos) << outcome.message;
  EXPECT_NE(observed.front().status_during_call.find("table=users status=FAILED rows=0 error=\"Failed to connect"),
            std::string::npos)
      << observed.front().status_during_call;
}

TEST_F(SyncOutcomeTest, ObserverRunsAfterTheStateIsTerminalAndTheTableIsReleased) {
  ASSERT_TRUE(manager_->StartSync("users"));
  ASSERT_FALSE(WaitForOutcome().empty());

  const auto observed = DrainAndCollect();
  ASSERT_EQ(observed.size(), 1U);
  EXPECT_EQ(observed.front().outcome.origin, SyncOrigin::kOperator);
  EXPECT_NE(observed.front().status_during_call.find("status=FAILED"), std::string::npos)
      << observed.front().status_during_call;
  EXPECT_FALSE(observed.front().table_still_syncing);
}

TEST_F(SyncOutcomeTest, StartThatThrowsLeavesTheTableAsItWas) {
  ASSERT_TRUE(manager_->StartSync("users"));
  ASSERT_EQ(DrainAndCollect().size(), 1U);
  const auto status_before = manager_->GetSyncStatus();
  ASSERT_NE(status_before.find("status=FAILED"), std::string::npos) << status_before;

  manager_->SetCurrentConfigProvider([]() -> config::Config { throw std::bad_alloc(); });
  EXPECT_THROW((void)manager_->StartSync("users"), std::bad_alloc);
  EXPECT_EQ(manager_->GetSyncStatus(), status_before);
  EXPECT_FALSE(manager_->IsAnySyncing());

  manager_->SetCurrentConfigProvider([this]() { return *config_; });
  const auto restarted = manager_->StartSync("users");
  EXPECT_TRUE(restarted) << restarted.error().to_string();
  EXPECT_EQ(DrainAndCollect().size(), 2U);
}

TEST_F(SyncOutcomeTest, RejectedStartReportsNothing) {
  manager_->RequestShutdown();
  EXPECT_FALSE(manager_->StartSync("users"));

  EXPECT_TRUE(DrainAndCollect().empty());
}

/// Holds the worker before its first cancellation check until released.
class SyncOutcomeHeldWorkerTest : public SyncOutcomeTest {
 protected:
  void SetUp() override {
    SyncOutcomeTest::SetUp();
    manager_->SetBeforeWorkerStartHookForTest([this]() {
      entered_.set_value();
      release_.get_future().wait();
    });
  }

  void StartAndHold() {
    ASSERT_TRUE(manager_->StartSync("users", SyncOrigin::kStartupLoader));
    ASSERT_EQ(entered_.get_future().wait_for(std::chrono::seconds(20)), std::future_status::ready);
  }

  std::promise<void> entered_;
  std::promise<void> release_;
};

TEST_F(SyncOutcomeHeldWorkerTest, SyncStopReportsCancelledByOperator) {
  StartAndHold();
  manager_->StopSync("users");
  release_.set_value();

  const auto observed = DrainAndCollect();
  ASSERT_EQ(observed.size(), 1U);
  EXPECT_EQ(observed.front().outcome.kind, SyncOutcomeKind::kCancelledByOperator);
  EXPECT_EQ(observed.front().outcome.code, mygram::utils::ErrorCode::kSuccess);
  EXPECT_EQ(observed.front().outcome.origin, SyncOrigin::kStartupLoader);
}

TEST_F(SyncOutcomeHeldWorkerTest, ShutdownReportsCancelledByShutdown) {
  StartAndHold();
  manager_->RequestShutdown();
  release_.set_value();

  const auto observed = DrainAndCollect();
  ASSERT_EQ(observed.size(), 1U);
  EXPECT_EQ(observed.front().outcome.kind, SyncOutcomeKind::kCancelledByShutdown);
  EXPECT_EQ(observed.front().outcome.code, mygram::utils::ErrorCode::kSuccess);
}

/// A SYNC of a table served by a scripted loopback source.
class SyncScriptedSourceTest : public SyncOperationManagerApiTest {
 protected:
  using Server = mysql::testing::FakeMysqlServer;
  using Row = std::vector<std::optional<std::string>>;

  static constexpr int kReadTimeoutMs = 10000;

  static Server::Session TwoRowTable() {
    Server::Session session;
    session.answers = {{"gtid_mode", {Row{"ON"}}},
                       {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                       {"IS_NULLABLE", {Row{"NO"}}},
                       {"gtid_executed", {Row{"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}}},
                       {"FROM `app`.`users`", {Row{"1", "first"}, Row{"2", "second"}}, {"id", "content"}}};
    return session;
  }

  void Start(Server::Session session) {
    server_ = std::make_unique<Server>(std::vector<Server::Session>{std::move(session)});
    auto& table = table_owners_["users"]->config;
    table.database = "app";
    table.text_source.column = "content";
    config_->replication.enable = false;
    config_->mysql.host = "127.0.0.1";
    config_->mysql.port = server_->port();
    config_->mysql.password.clear();
    config_->mysql.read_timeout_ms = kReadTimeoutMs;
    manager_ =
        std::make_unique<SyncOperationManager>(table_ptrs_, config_.get(), nullptr, nullptr, nullptr, &coordinator_);
    ASSERT_TRUE(manager_->StartSync("users"));
  }

  bool SourceReceived(const std::string& fragment) const {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto statements = server_->statements();
      if (std::any_of(statements.begin(), statements.end(),
                      [&](const std::string& statement) { return statement.find(fragment) != std::string::npos; })) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
  }

  void TearDown() override {
    SyncOperationManagerApiTest::TearDown();
    server_.reset();
  }

  OperationCoordinator coordinator_;
  std::unique_ptr<Server> server_;
};

TEST_F(SyncScriptedSourceTest, StopReleasesTheLongOperationSlotWhileTheSourceIsSilent) {
  auto session = TwoRowTable();
  session.unanswered = "FROM `app`.`users`";
  Start(std::move(session));
  ASSERT_TRUE(SourceReceived("FROM `app`.`users`"));
  ASSERT_TRUE(coordinator_.GetActive().has_value());

  manager_->StopSync("users");

  EXPECT_TRUE(coordinator_.WaitForIdle(std::chrono::milliseconds(kReadTimeoutMs / 2)));
  EXPECT_TRUE(coordinator_.Acquire(LongOperation::kDumpSave, "start DUMP SAVE", ""));
  EXPECT_NE(manager_->GetSyncStatus().find("table=users status=CANCELLED"), std::string::npos)
      << manager_->GetSyncStatus();
}

TEST_F(SyncScriptedSourceTest, StopEndsASessionSetupTheSourceDoesNotAnswer) {
  auto session = TwoRowTable();
  session.unanswered = "SET SESSION time_zone";
  Start(std::move(session));
  ASSERT_TRUE(SourceReceived("SET SESSION time_zone"));

  manager_->StopSync("users");

  EXPECT_TRUE(coordinator_.WaitForIdle(std::chrono::milliseconds(kReadTimeoutMs / 2)));
  EXPECT_NE(manager_->GetSyncStatus().find("table=users status=CANCELLED"), std::string::npos)
      << manager_->GetSyncStatus();
}

TEST_F(SyncScriptedSourceTest, ShutdownEndsASessionSetupTheSourceDoesNotAnswer) {
  auto session = TwoRowTable();
  session.unanswered = "SET SESSION time_zone";
  Start(std::move(session));
  ASSERT_TRUE(SourceReceived("SET SESSION time_zone"));

  manager_->RequestShutdown();

  EXPECT_TRUE(coordinator_.WaitForIdle(std::chrono::milliseconds(kReadTimeoutMs / 2)));
  EXPECT_NE(manager_->GetSyncStatus().find("table=users status=CANCELLED"), std::string::npos)
      << manager_->GetSyncStatus();
}

TEST_F(SyncScriptedSourceTest, FailureCountsTheRowsOfAnIncompleteBatch) {
  constexpr uint16_t kLockDeadlock = 1213;
  auto session = TwoRowTable();
  session.match = "COMMIT";
  session.error_code = kLockDeadlock;
  Start(std::move(session));

  ASSERT_TRUE(coordinator_.WaitForIdle(std::chrono::seconds(20)));
  EXPECT_NE(manager_->GetSyncStatus().find("table=users status=FAILED rows=2 "), std::string::npos)
      << manager_->GetSyncStatus();
}

}  // namespace
}  // namespace mygramdb::server

#endif  // USE_MYSQL
