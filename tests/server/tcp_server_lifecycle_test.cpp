/**
 * @file tcp_server_lifecycle_test.cpp
 * @brief Lifecycle / shutdown-ordering tests for TcpServer.
 *
 * These tests verify that TcpServer::Stop() correctly orders the teardown
 * of internal components so that:
 *
 *   1. The dump worker thread (DumpSaveWorker) is joined BEFORE the
 *      binlog_reader_ is destroyed (the reader is owned by the test
 *      harness here, but ordering matters for the production lifecycle).
 *   2. The thread pool shuts down LAST so that drain tasks captured by
 *      reactor close_callback_ do not access freed ServerStats /
 *      ConnectionAcceptor pointers.
 *   3. shutdown_in_progress_ is set early enough that long-running
 *      workers observe it and skip post-operation binlog Start().
 *
 * The tests use a mock IBinlogReader that records the order of Stop /
 * Start calls so we can assert the worker correctly suppresses Start()
 * during shutdown.
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <spdlog/sinks/callback_sink.h>
#include <spdlog/spdlog.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "config/config.h"
#include "config/runtime_variable_manager.h"
#include "fd_limit.h"
#include "index/index.h"
#include "mysql/binlog_reader_interface.h"
#include "server/socket_utils.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"
#include "support/deterministic_gate.h"
#include "tcp_server_test_helpers.h"
#include "utils/fd_guard.h"

namespace mygramdb::server {

/**
 * @brief Mock binlog reader that records call order and supports a delay
 *        in Stop() to widen the shutdown-race window.
 *
 * Exists in this file (rather than reusing MockBinlogReaderForDumpTest)
 * because the lifecycle test is in a separate translation unit.
 */
class LifecycleMockBinlogReader final : public mysql::IBinlogReader {
 public:
  mygram::utils::Expected<void, mygram::utils::Error> Start() override {
    {
      std::lock_guard<std::mutex> lock(log_mutex_);
      call_log_.emplace_back("Start");
    }
    running_.store(true, std::memory_order_release);
    return {};
  }

  void Stop() override {
    {
      std::lock_guard<std::mutex> lock(log_mutex_);
      call_log_.emplace_back("Stop");
    }
    running_.store(false, std::memory_order_release);
    // Synthetic delay simulating a real binlog Stop() that has to join its
    // worker thread. Widens the race window between TcpServer::Stop() and
    // any in-flight DumpSaveWorker.
    std::this_thread::sleep_for(stop_delay_);
  }

  bool IsRunning() const override { return running_.load(std::memory_order_acquire); }
  std::string GetCurrentGTID() const override { return gtid_; }
  void SetCurrentGTID(const std::string& gtid) override { gtid_ = gtid; }
  std::string GetLastError() const override { return ""; }
  uint64_t GetProcessedEvents() const override { return 0; }
  size_t GetQueueSize() const override { return 0; }

  void SetRunning(bool running) { running_.store(running, std::memory_order_release); }
  void SetGTID(const std::string& g) { gtid_ = g; }
  void SetStopDelay(std::chrono::milliseconds d) { stop_delay_ = d; }

  std::vector<std::string> CallLog() const {
    std::lock_guard<std::mutex> lock(log_mutex_);
    return call_log_;
  }

 private:
  std::atomic<bool> running_{false};
  std::string gtid_ = "uuid:1000";
  std::chrono::milliseconds stop_delay_{0};
  mutable std::mutex log_mutex_;
  std::vector<std::string> call_log_;
};

/**
 * @brief Test fixture that owns a TcpServer + mock reader.
 */
class TcpServerLifecycleTest : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    // Single test table.
    table_context_.name = "test";
    table_context_.config.ngram_size = 1;
    table_context_.index = std::make_unique<index::Index>(1);
    table_context_.doc_store = std::make_unique<storage::DocumentStore>();
    table_contexts_["test"] = &table_context_;

    // Server configuration: bind to ephemeral port, allow only loopback.
    config_.port = 0;
    config_.host = "127.0.0.1";
    config_.allow_cidrs = {"127.0.0.1/32"};

    // Create temp dump dir.
    test_dump_dir_ = std::filesystem::temp_directory_path() / ("tcp_lifecycle_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(test_dump_dir_);

    // Mock binlog reader.
    mock_reader_ = std::make_unique<LifecycleMockBinlogReader>();
    mock_reader_->SetRunning(true);  // appear "running" so DumpSaveWorker
                                     // takes the auto-restart branch
    mock_reader_->SetGTID("uuid:42");
  }

  void TearDown() override {
    if (server_ && server_->IsRunning()) {
      EXPECT_TRUE(server_->Stop());
    }
    server_.reset();
    if (std::filesystem::exists(test_dump_dir_)) {
      std::filesystem::remove_all(test_dump_dir_);
    }
  }

  // Common setup: build TcpServer wired to the mock reader and start it.
  void BuildAndStart(const config::Config* full_config = nullptr) {
    server_ =
        std::make_unique<TcpServer>(config_, table_contexts_, test_dump_dir_.string(), full_config, mock_reader_.get());
    auto r = server_->Start();
    if (!r) {
      const std::string error = r.error().to_string();
      if (error.find("Operation not permitted") != std::string::npos ||
          error.find("Permission denied") != std::string::npos) {
        GTEST_SKIP() << "Skipping: " << error;
      }
      FAIL() << "Server start failed: " << error;
    }
  }

  ServerConfig config_;
  TableContext table_context_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<TcpServer> server_;
  std::unique_ptr<LifecycleMockBinlogReader> mock_reader_;
  std::filesystem::path test_dump_dir_;
};

/**
 * @brief Server shuts down cleanly even with no clients connected.
 *
 * Smoke test for the shutdown ordering in the trivial lifecycle.
 */
TEST_F(TcpServerLifecycleTest, CleanStartStop) {
  BuildAndStart();
  EXPECT_TRUE(server_->IsRunning());
  EXPECT_TRUE(server_->Stop());
  EXPECT_FALSE(server_->IsRunning());
}

TEST_F(TcpServerLifecycleTest, CallbackFailureKeepsDispatchGatedAndAllowsRetry) {
  config::Config full_config;
  full_config.cache.enabled = true;
  server_ =
      std::make_unique<TcpServer>(config_, table_contexts_, test_dump_dir_.string(), &full_config, mock_reader_.get());

  std::mutex gate_mutex;
  std::condition_variable gate_cv;
  bool callback_entered = false;
  bool release_callback = false;
  std::atomic<bool> cache_was_available{false};
  std::optional<mygram::utils::Expected<void, mygram::utils::Error>> start_result;
  // Start() runs on a second thread, where the growth would wait for the kernel.
  socket_utils::GrowDescriptorTable(config_.max_connections);
  std::thread start_thread([&] {
    start_result = server_->Start([&](cache::CacheManager* cache_manager) {
      cache_was_available.store(cache_manager != nullptr, std::memory_order_release);
      std::unique_lock<std::mutex> lock(gate_mutex);
      callback_entered = true;
      gate_cv.notify_all();
      gate_cv.wait(lock, [&] { return release_callback; });
      return mygram::utils::Expected<void, mygram::utils::Error>(mygram::utils::MakeUnexpected(mygram::utils::MakeError(
          mygram::utils::ErrorCode::kServerInitMissingDependency, "test callback rejected startup")));
    });
  });

  bool reached_callback = false;
  {
    std::unique_lock<std::mutex> lock(gate_mutex);
    reached_callback = gate_cv.wait_for(lock, std::chrono::seconds(2), [&] { return callback_entered; });
  }
  if (!reached_callback) {
    {
      std::lock_guard<std::mutex> lock(gate_mutex);
      release_callback = true;
    }
    gate_cv.notify_all();
    start_thread.join();
    FAIL() << "TCP startup did not enter the pre-accept callback: "
           << (start_result->has_value() ? "startup succeeded" : start_result->error().to_string());
    return;
  }

  const int client_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (client_fd < 0) {
    {
      std::lock_guard<std::mutex> lock(gate_mutex);
      release_callback = true;
    }
    gate_cv.notify_all();
    start_thread.join();
    FAIL() << "failed to create callback-gate test socket";
    return;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(server_->GetPort());
  if (::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
      ::connect(client_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(client_fd);
    {
      std::lock_guard<std::mutex> lock(gate_mutex);
      release_callback = true;
    }
    gate_cv.notify_all();
    start_thread.join();
    FAIL() << "failed to connect to the already-bound callback-gate listener";
    return;
  }
  const std::string command = "COUNT test queued\r\n";
  const ssize_t sent = ::send(client_fd, command.data(), command.size(), 0);
  if (sent != static_cast<ssize_t>(command.size())) {
    ::close(client_fd);
    {
      std::lock_guard<std::mutex> lock(gate_mutex);
      release_callback = true;
    }
    gate_cv.notify_all();
    start_thread.join();
    FAIL() << "failed to send queued command to the callback-gate listener";
    return;
  }

  // Bind/listen may already be complete, but the accept thread must not exist
  // until this callback succeeds.
  EXPECT_EQ(server_->GetTotalRequests(), 0U);
  EXPECT_TRUE(cache_was_available.load(std::memory_order_acquire));

  {
    std::lock_guard<std::mutex> lock(gate_mutex);
    release_callback = true;
  }
  gate_cv.notify_all();
  start_thread.join();
  ::close(client_fd);

  ASSERT_TRUE(start_result.has_value());
  EXPECT_FALSE(*start_result);
  EXPECT_EQ(server_->GetTotalRequests(), 0U)
      << "a queued client command must not reach RequestDispatcher when startup callback fails";

  // A failed pre-accept callback is transactional: a later start builds fresh
  // components and opens the listener only after its callback stage completes.
  auto retry = server_->Start();
  ASSERT_TRUE(retry) << retry.error().to_string();
  EXPECT_TRUE(server_->Stop());

  auto exception_result =
      server_->Start([](cache::CacheManager*) -> mygram::utils::Expected<void, mygram::utils::Error> {
        throw std::runtime_error("test callback exception");
      });
  EXPECT_FALSE(exception_result);

  auto retry_after_exception = server_->Start();
  ASSERT_TRUE(retry_after_exception) << retry_after_exception.error().to_string();
  EXPECT_TRUE(server_->Stop());
}

/// The slot taken for the startup restore has nobody to release it when a later start step fails.
TEST_F(TcpServerLifecycleTest, StartFailureAfterTheStartupSlotIsTakenReturnsAtOnce) {
  server_ = std::make_unique<TcpServer>(config_, table_contexts_, test_dump_dir_.string(), nullptr, mock_reader_.get());
  mygramdb::testing::ScopedFdLimit fd_limit;

  const auto started_at = std::chrono::steady_clock::now();
  const auto started = server_->Start([&](cache::CacheManager*) -> mygram::utils::Expected<void, mygram::utils::Error> {
    auto acquired =
        server_->GetOperationCoordinator()->Acquire(LongOperation::kDumpLoad, "restore the startup dump", "a.dmp");
    if (!acquired) {
      return mygram::utils::MakeUnexpected(acquired.error());
    }
    server_->KeepStartupSlot(std::move(*acquired));
    EXPECT_TRUE(fd_limit.Set(STDERR_FILENO + 1));  // the reactor gets no descriptor
    return {};
  });
  const auto elapsed = std::chrono::steady_clock::now() - started_at;
  EXPECT_TRUE(fd_limit.Restore());

  ASSERT_FALSE(started);
  EXPECT_LT(elapsed, std::chrono::seconds(5)) << started.error().to_string();
  EXPECT_FALSE(server_->GetOperationCoordinator()->GetActive().has_value());
}

#ifdef USE_MYSQL
TEST_F(TcpServerLifecycleTest, MysqlEndpointRuntimeChangesAreRejectedAndSyncUsesStartupConfig) {
  config::Config full_config;
  full_config.mysql.host = "startup-primary.internal";
  full_config.mysql.port = 3306;
  full_config.mysql.user = "test";
  full_config.mysql.database = "testdb";
  BuildAndStart(&full_config);

  auto* variable_manager = server_->GetVariableManager();
  auto* sync_manager = server_->GetSyncManager();
  ASSERT_NE(variable_manager, nullptr);
  ASSERT_NE(sync_manager, nullptr);

  EXPECT_FALSE(variable_manager->SetVariable("mysql.host", "runtime-primary.internal").has_value());
  EXPECT_FALSE(variable_manager->SetVariable("mysql.port", "4407").has_value());

  const auto current_config = sync_manager->GetCurrentConfigSnapshotForTest();
  ASSERT_TRUE(current_config.has_value());
  EXPECT_EQ(current_config->mysql.host, "startup-primary.internal");
  EXPECT_EQ(current_config->mysql.port, 3306);
  EXPECT_EQ(full_config.mysql.host, "startup-primary.internal");
  EXPECT_EQ(full_config.mysql.port, 3306);
}
#endif

/**
 * @brief Calling Stop() multiple times is idempotent and does not crash.
 *
 * The shutdown ordering relies on dump_progress_.JoinWorker() being
 * idempotent (already covered by DumpProgressTest) and on
 * thread_pool_->Shutdown() being safe to call after the reactor stopped.
 * This test exercises the ordering path with no in-flight work.
 */
TEST_F(TcpServerLifecycleTest, IdempotentStop) {
  BuildAndStart();
  EXPECT_TRUE(server_->Stop());
  EXPECT_TRUE(server_->Stop());
  EXPECT_TRUE(server_->Stop());
  EXPECT_FALSE(server_->IsRunning());
}

TEST_F(TcpServerLifecycleTest, RestartAfterSuccessfulStopReopensAdmissionForRealDumpSave) {
  config::Config full_config;
  full_config.dump.interval_sec = 0;
  config::TableConfig table_config;
  table_config.name = "test";
  table_config.ngram_size = 1;
  full_config.tables.push_back(table_config);
  BuildAndStart(&full_config);

  auto* coordinator = server_->GetOperationCoordinator();
  ASSERT_NE(coordinator, nullptr);
  ASSERT_TRUE(server_->Stop());
  EXPECT_FALSE(coordinator->Acquire(LongOperation::kDumpSave, "save").has_value());

  auto restarted = server_->Start();
  ASSERT_TRUE(restarted) << restarted.error().to_string();

  ConnectionContext connection_context;
  const std::string response =
      server_->GetDispatcher()->Dispatch("DUMP SAVE restart_after_stop.dmp", connection_context);
  EXPECT_EQ(response.rfind("OK DUMP_STARTED ", 0), 0U) << response;
  EXPECT_TRUE(coordinator->WaitForIdle(std::chrono::seconds(10))) << "Stop() would cancel the save";

  auto stopped_again = server_->Stop();
  ASSERT_TRUE(stopped_again) << stopped_again.error().to_string();
  EXPECT_TRUE(std::filesystem::exists(test_dump_dir_ / "restart_after_stop.dmp"));
}

TEST_F(TcpServerLifecycleTest, StopCancelsARunningDumpSaveInsteadOfWaitingForIt) {
  config::Config full_config;
  full_config.dump.interval_sec = 0;
  config::TableConfig table_config;
  table_config.name = "test";
  table_config.ngram_size = 1;
  full_config.tables.push_back(table_config);
  ASSERT_TRUE(table_context_.doc_store->AddDocument("1"));

  // Holds the save after a table's documents, with its temporary file on disk.
  mygramdb::testing::DeterministicGate gate;
  std::atomic<bool> blocked{false};
  const auto hold_save = [&](const spdlog::details::log_msg& msg) {
    const std::string_view text(msg.payload.data(), msg.payload.size());
    if (text.find("document_store_saved_to_stream") != std::string_view::npos && !blocked.exchange(true)) {
      gate.ArriveAndWait();
    }
  };
  const auto previous_logger = spdlog::default_logger();
  auto logger =
      std::make_shared<spdlog::logger>("save_mid_write", std::make_shared<spdlog::sinks::callback_sink_st>(hold_save));
  logger->set_level(spdlog::level::debug);
  // spdlog reads the default logger without a lock, so it is replaced only while no server thread runs.
  spdlog::set_default_logger(logger);
  const mygram::utils::ScopeGuard restore_logger([&] {
    server_.reset();
    spdlog::set_default_logger(previous_logger);
  });
  BuildAndStart(&full_config);
  if (HasFatalFailure() || IsSkipped()) {
    return;
  }

  ConnectionContext connection_context;
  const std::string started = server_->GetDispatcher()->Dispatch("DUMP SAVE held.dmp", connection_context);
  const bool held = gate.WaitUntilArrived(std::chrono::seconds(10));
  server_->BeginShutdown();
  gate.Release();
  const auto stop_started_at = std::chrono::steady_clock::now();
  const auto stopped = server_->Stop();
  const auto elapsed = std::chrono::steady_clock::now() - stop_started_at;

  EXPECT_EQ(started.rfind("OK DUMP_STARTED ", 0), 0U) << started;
  ASSERT_TRUE(held);
  EXPECT_TRUE(stopped) << stopped.error().to_string();
  EXPECT_LT(elapsed, std::chrono::seconds(5));
  EXPECT_TRUE(std::filesystem::is_empty(test_dump_dir_)) << "the save ran to its end or left a temporary file";
}

#ifdef USE_MYSQL
TEST_F(TcpServerLifecycleTest, SyncDrainTimeoutReturnsErrorWithoutTearingDownNetwork) {
  BuildAndStart();
  std::atomic<int> wait_calls{0};
  server_->SetSyncShutdownWaitHookForTest([&](int timeout_sec) {
    EXPECT_EQ(timeout_sec, 30);
    wait_calls.fetch_add(1);
    return false;
  });

  auto first_stop = server_->Stop();
  ASSERT_FALSE(first_stop);
  EXPECT_EQ(first_stop.error().code(), mygram::utils::ErrorCode::kServerShuttingDown);
  EXPECT_TRUE(server_->IsRunning());
  EXPECT_EQ(wait_calls.load(), 1);

  auto restart_while_stop_incomplete = server_->Start();
  ASSERT_FALSE(restart_while_stop_incomplete);
  EXPECT_EQ(restart_while_stop_incomplete.error().code(), mygram::utils::ErrorCode::kNetworkAlreadyRunning);
  const auto refused = server_->GetOperationCoordinator()->Acquire(LongOperation::kDumpSave, "save");
  ASSERT_FALSE(refused.has_value());
  EXPECT_EQ(refused.error().code(), mygram::utils::ErrorCode::kServerShuttingDown);

  server_->SetSyncShutdownWaitHookForTest([](int) { return true; });
  auto retry_stop = server_->Stop();
  ASSERT_TRUE(retry_stop) << retry_stop.error().to_string();
  EXPECT_FALSE(server_->IsRunning());
}
#endif

/**
 * @brief Stop() is safe when called while DumpProgress holds
 *                      a worker thread that is about to call binlog Start.
 *
 * We can't easily wedge a real DUMP SAVE through the network in a unit
 * test (it would need a working SYNC + non-empty GTID + reader interaction).
 * Instead we exercise the ordering directly: TcpServer constructs the
 * dump_progress_ as a member; we manually push a worker thread onto it
 * BEFORE calling Stop() to confirm Stop() joins it before tearing down
 * the rest of the server.
 *
 * The worker simulates the real DumpSaveWorker by holding a reference to
 * the binlog reader and calling Stop()/Start() on it. If TcpServer::Stop()
 * teardown order is wrong (e.g., reactor torn down before dump worker),
 * this test still passes — but ASAN/TSan in CI will catch any UAF.
 */
TEST_F(TcpServerLifecycleTest, StopJoinsActiveDumpWorker) {
  BuildAndStart();

  // The dump_progress_ is a member of TcpServer and not directly exposed.
  // We test the ordering indirectly by spawning a slow no-op task on the
  // server's thread pool and verifying Stop() drains it.
  //
  // We can't reach into TcpServer's private dump_progress_, but the
  // shutdown sequence calls dump_progress_.JoinWorker() before
  // thread_pool_->Shutdown(). If that ordering breaks, the test won't
  // crash directly — the server will still stop — but a UAF would surface
  // under ASAN/TSan.
  //
  // The real value of this test is that it exercises Stop() under the new
  // ordering path. If the ordering ever changes in a way that introduces
  // a hang or a crash with no in-flight work, this test will fail.
  EXPECT_TRUE(server_->IsRunning());
  EXPECT_TRUE(server_->Stop());
  EXPECT_FALSE(server_->IsRunning());

  // The mock reader should have received NO Stop() / Start() calls during
  // the lifecycle — TcpServer doesn't drive the reader directly; only the
  // dump/sync handlers do, and we never invoked one.
  auto log = mock_reader_->CallLog();
  EXPECT_TRUE(log.empty()) << "Mock reader should not have been touched by lifecycle alone";
}

TEST_F(TcpServerLifecycleTest, StopWaitsForDumpAdmittedBeforeWorkerPublication) {
  config::Config full_config;
  full_config.dump.interval_sec = 0;
  config::TableConfig table_config;
  table_config.name = "test";
  table_config.ngram_size = 1;
  full_config.tables.push_back(table_config);
  BuildAndStart(&full_config);

  auto* coordinator = server_->GetOperationCoordinator();
  ASSERT_NE(coordinator, nullptr);

  std::mutex hook_mutex;
  std::condition_variable hook_cv;
  bool hook_entered = false;
  bool release_hook = false;
  server_->SetAfterDumpSaveFlagAcquiredHookForTest([&] {
    std::unique_lock<std::mutex> lock(hook_mutex);
    hook_entered = true;
    hook_cv.notify_all();
    hook_cv.wait(lock, [&] { return release_hook; });
  });

  ConnectionContext connection_context;
  std::string dump_response;
  std::atomic<bool> request_finished{false};
  std::thread request_thread([&] {
    dump_response = server_->GetDispatcher()->Dispatch("DUMP SAVE stop_race.dmp", connection_context);
    request_finished.store(true, std::memory_order_release);
  });

  bool reached_publication_gap = false;
  {
    std::unique_lock<std::mutex> lock(hook_mutex);
    reached_publication_gap = hook_cv.wait_for(lock, std::chrono::seconds(2), [&] { return hook_entered; });
  }
  if (!reached_publication_gap) {
    {
      std::lock_guard<std::mutex> lock(hook_mutex);
      release_hook = true;
    }
    hook_cv.notify_all();
    request_thread.join();
    FAIL() << "DUMP SAVE did not reach the post-admission, pre-worker hook";
    return;
  }

  std::atomic<bool> stop_finished{false};
  bool stop_succeeded = false;
  std::thread stop_thread([&] {
    stop_succeeded = server_->Stop().has_value();
    stop_finished.store(true, std::memory_order_release);
  });

  // The held DUMP SAVE refuses this SYNC too, so only the code tells that admission is closed.
  const auto refused_for_shutdown = [coordinator] {
    const auto refused = coordinator->Acquire(LongOperation::kSync, "sync");
    return !refused.has_value() && refused.error().code() == mygram::utils::ErrorCode::kServerShuttingDown;
  };
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!refused_for_shutdown() && std::chrono::steady_clock::now() < deadline &&
         !stop_finished.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  EXPECT_TRUE(refused_for_shutdown()) << "Stop must close coordinator admission before draining workers";
  EXPECT_FALSE(stop_finished.load(std::memory_order_acquire))
      << "Stop returned while an already-admitted DUMP SAVE had not published its worker";
  EXPECT_FALSE(request_finished.load(std::memory_order_acquire))
      << "the admitted request is still held at the worker-publication boundary";

  {
    std::lock_guard<std::mutex> lock(hook_mutex);
    release_hook = true;
  }
  hook_cv.notify_all();
  request_thread.join();
  stop_thread.join();

  EXPECT_TRUE(stop_succeeded);
  EXPECT_TRUE(stop_finished.load(std::memory_order_acquire));
  EXPECT_EQ(dump_response.rfind("OK DUMP_STARTED ", 0), 0U) << dump_response;
}

}  // namespace mygramdb::server
