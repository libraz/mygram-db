/**
 * @file binlog_reader_core_test.cpp
 * @brief Unit tests for binlog reader - Core lifecycle and queue operations
 */

#include "binlog_test_fixtures.h"
#include "support/deterministic_gate.h"

#ifdef USE_MYSQL

#include <future>

using namespace binlog_test;

/**
 * @brief Validate Start/Stop lifecycle without a real MySQL connection
 */
TEST_F(BinlogReaderFixture, StartStopLifecycleWithoutConnection) {
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_FALSE(reader_->Start());
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_NE(reader_->GetLastError().find("connection not established"), std::string::npos);

  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());

  // Calling Stop multiple times should be safe
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Ensure Start reports an error when the reader is already running
 */
TEST_F(BinlogReaderFixture, RejectsDoubleStart) {
  ReaderAccess::Running(*reader_) = true;
  EXPECT_FALSE(reader_->Start());
  EXPECT_NE(reader_->GetLastError().find("already running"), std::string::npos);
}

TEST_F(BinlogReaderFixture, IsRunningTracksActiveMutatingThreadsBeforeJoin) {
  // Initially not running
  EXPECT_FALSE(reader_->IsRunning());

  // Simulate running state
  ReaderAccess::Running(*reader_) = true;
  ReaderAccess::ActiveThreads(*reader_) = 2;
  EXPECT_TRUE(reader_->IsRunning());

  // A fatal worker exit requests stop while the reader can still mutate state.
  ReaderAccess::ShouldStop(*reader_) = true;
  ReaderAccess::ActiveThreads(*reader_) = 1;
  EXPECT_TRUE(reader_->IsRunning());

  // Once both threads have actually exited, status is stopped even though
  // Stop() still owns the responsibility to join their thread objects.
  ReaderAccess::ActiveThreads(*reader_) = 0;
  EXPECT_FALSE(reader_->IsRunning());

  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load());
}

TEST_F(BinlogReaderFixture, StartingStateDoesNotChangeThreadLivenessContract) {
  ReaderAccess::Running(*reader_) = true;
  ReaderAccess::Starting(*reader_) = true;
  ReaderAccess::ActiveThreads(*reader_) = 0;

  EXPECT_TRUE(reader_->IsStarting());
  EXPECT_FALSE(reader_->IsRunning());

  ReaderAccess::Starting(*reader_) = false;
  ReaderAccess::Running(*reader_) = false;
}

TEST_F(BinlogReaderFixture, ReconnectBackoffEscalatesAndIsBounded) {
  ReaderAccess::Config(*reader_).reconnect_delay_ms = 25;
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 1), 25);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 2), 50);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 9), 225);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 10), 250);
  EXPECT_EQ(ReaderAccess::ReconnectBackoffDelayMs(*reader_, 11), 250);
}

TEST_F(BinlogReaderFixture, ReconnectBackoffCanBeCancelledByShutdown) {
  ReaderAccess::Config(*reader_).reconnect_delay_ms = 1000;
  mygramdb::testing::DeterministicGate about_to_wait;
  std::atomic<bool> completed_full_delay{true};

  std::thread waiter([&] {
    about_to_wait.ArriveAndWait();
    completed_full_delay.store(ReaderAccess::WaitForReconnectBackoff(*reader_, 10), std::memory_order_release);
  });

  ASSERT_TRUE(about_to_wait.WaitUntilArrived(std::chrono::seconds(2)));
  about_to_wait.Release();
  ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release);
  ReaderAccess::QueueCv(*reader_).notify_all();
  waiter.join();

  EXPECT_FALSE(completed_full_delay.load(std::memory_order_acquire));
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
}

TEST_F(BinlogReaderFixture, StopFlagAlwaysWakesAWorkerWaitingInPopEvent) {
  constexpr int kRounds = 500;
  for (int round = 0; round < kRounds; ++round) {
    ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
    std::promise<void> returned;
    auto returned_future = returned.get_future();
    std::thread worker([&] {
      EXPECT_EQ(ReaderAccess::PopEvent(*reader_), nullptr);
      returned.set_value();
    });
    ReaderAccess::ShouldStop(*reader_).store(true, std::memory_order_release);
    ReaderAccess::WakeQueueWaiters(*reader_);
    const bool woke = returned_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    if (!woke) {
      // Release the stranded worker so the failure is reported instead of hanging the suite.
      ReaderAccess::WakeQueueWaiters(*reader_);
    }
    worker.join();
    ASSERT_TRUE(woke) << "worker stayed blocked in PopEvent in round " << round;
  }
  ReaderAccess::ShouldStop(*reader_).store(false, std::memory_order_release);
}

TEST_F(BinlogReaderFixture, ReestablishedConnectionIsNotClosedBeforeNextStreamOpen) {
  EXPECT_FALSE(ReaderAccess::ShouldCloseStreamAfterReadLoop(true));
  EXPECT_TRUE(ReaderAccess::ShouldCloseStreamAfterReadLoop(false));
}

/**
 * @brief A reopen starts from the applied position with nothing left over from the previous stream.
 *
 * Events still queued would be delivered a second time by the new stream, and a
 * pending partial transaction would trip the commit check of the replay.
 */
TEST_F(BinlogReaderFixture, ReopenDiscardsWhatThePreviousStreamQueued) {
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  BinlogEvent applied = MakeEvent(BinlogEventType::INSERT, "51", 1, "text");
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, applied));  // leaves 51 pending its COMMIT
  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "52", 1, "text")));
  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "53", 1, "text")));
  ASSERT_EQ(reader_->GetQueueSize(), 2U);

  EXPECT_EQ(ReaderAccess::TakeResumePosition(*reader_), "ffffffff-0000-0000-0000-000000000001:1-50");

  EXPECT_EQ(reader_->GetQueueSize(), 0U);
  // The replay of transaction 52 commits cleanly: nothing of 51 is pending.
  BinlogEvent replay = MakeEvent(BinlogEventType::INSERT, "52", 1, "text");
  ASSERT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, replay));
  BinlogEvent commit;
  commit.type = BinlogEventType::COMMIT;
  commit.gtid = replay.gtid;
  EXPECT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit));
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50:52");
}

/**
 * @brief Every stream (re)open forgets table ids.
 */
TEST_F(BinlogReaderFixture, SchemaCacheResetForgetsEveryTableId) {
  TableMetadata monitored;
  monitored.table_id = 7;
  monitored.database_name = "app";
  monitored.table_name = table_config_.name;
  ReaderAccess::SchemaCache(*reader_).RecordTableMap(monitored);
  ReaderAccess::SchemaCache(*reader_).RecordSuppressedTableMap(8);

  ReaderAccess::SchemaCache(*reader_).Reset();

  EXPECT_EQ(ReaderAccess::SchemaCache(*reader_).table_maps().Size(), 0U);
  EXPECT_FALSE(ReaderAccess::SchemaCache(*reader_).IsSuppressed(8));
}

/**
 * @brief Verify Start cleans up stale stopping state
 *
 * When the reader thread self-exits (should_stop_=true, running_=true),
 * Start() should clean up stale state and proceed (failing later at
 * connection validation since there's no real MySQL connection).
 * After failure, running_ must be false so a subsequent Start() can retry.
 */
TEST_F(BinlogReaderFixture, StartCleansUpStaleStoppingState) {
  // Simulate stale stopping state: reader thread self-exited
  ReaderAccess::Running(*reader_) = true;
  ReaderAccess::ShouldStop(*reader_) = true;
  // Threads that already returned still have to be joined before they are dropped.
  ReaderAccess::ReaderThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::WorkerThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::MetadataConnection(*reader_) = std::make_unique<Connection>(connection_config_);

  // Start cleans up stale state, then fails at connection validation
  auto result = reader_->Start();
  EXPECT_FALSE(result);

  // running_ must be false after failed Start() to allow retry
  EXPECT_FALSE(ReaderAccess::Running(*reader_).load());
  EXPECT_EQ(ReaderAccess::ReaderThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::WorkerThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::MetadataConnection(*reader_), nullptr);
}

/**
 * @brief Verify Stop resets should_stop_ flag after completion
 *
 * After Stop() completes, should_stop_ should be reset to false
 * so that subsequent Start() calls work correctly.
 */
TEST_F(BinlogReaderFixture, StopResetsShouldStopFlag) {
  // Simulate running state
  ReaderAccess::Running(*reader_) = true;
  // Threads that already returned still have to be joined before they are dropped.
  ReaderAccess::ReaderThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::WorkerThread(*reader_) = std::make_unique<std::thread>([] {});
  ReaderAccess::MetadataConnection(*reader_) = std::make_unique<Connection>(connection_config_);

  // Stop should set should_stop_ temporarily and then reset it
  reader_->Stop();

  // After Stop completes, both flags should be false
  EXPECT_FALSE(ReaderAccess::Running(*reader_).load());
  EXPECT_FALSE(ReaderAccess::ShouldStop(*reader_).load());
  EXPECT_EQ(ReaderAccess::ReaderThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::WorkerThread(*reader_), nullptr);
  EXPECT_EQ(ReaderAccess::MetadataConnection(*reader_), nullptr);
}

/**
 * @brief Exercise queue push/pop helpers without worker threads
 */
TEST_F(BinlogReaderFixture, PushAndPopEvents) {
  auto first = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1));
  ReaderAccess::PushEvent(*reader_, std::move(first));
  EXPECT_EQ(reader_->GetQueueSize(), 1);

  auto popped = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped, nullptr);
  EXPECT_EQ(popped->primary_key, "1");
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

TEST(BinlogReaderDDLTest, ClassifyTruncateOnlyForTruncateTableStatement) {
  const auto articles = MakeDefaultTableConfig();
  EXPECT_EQ(BinlogEvent::ClassifyDDL("TRUNCATE TABLE articles", articles), DDLType::kTruncate);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("truncate table `articles`", articles), DDLType::kTruncate);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles CHANGE old_col truncate_data TEXT", articles),
            DDLType::kAlter);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles DROP COLUMN truncate_data", articles), DDLType::kAlter);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("SET @noop = 1; DROP TABLE articles", articles), DDLType::kDrop);
  // The type comes from the first statement naming the table, not the first DDL.
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE users ADD COLUMN x INT; DROP TABLE articles", articles),
            DDLType::kDrop);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("TRUNCATE TABLE users", articles), DDLType::kUnknown);
}

TEST(BinlogReaderDDLTest, ClassifyAlterTableRenameAsRename) {
  const auto articles = MakeDefaultTableConfig();
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE staging RENAME TO articles", articles), DDLType::kRename);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles RENAME AS articles_old", articles), DDLType::kRename);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles RENAME COLUMN a TO b", articles), DDLType::kAlter);
  EXPECT_EQ(BinlogEvent::ClassifyDDL("ALTER TABLE articles ADD COLUMN c TEXT DEFAULT 'RENAME TO x'", articles),
            DDLType::kAlter);
}

/**
 * @brief Verify PushEvent blocks when queue is full until space becomes available
 */
TEST_F(BinlogReaderFixture, PushBlocksWhenQueueFull) {
  ReaderAccess::Config(*reader_).queue_size = 1;
  auto first = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1));
  ReaderAccess::PushEvent(*reader_, std::move(first));

  std::atomic<bool> second_pushed{false};
  std::thread producer([&] {
    auto second = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1));
    ReaderAccess::PushEvent(*reader_, std::move(second));
    second_pushed.store(true);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_FALSE(second_pushed.load());

  auto popped = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped, nullptr);
  producer.join();
  EXPECT_TRUE(second_pushed.load());

  // Drain queue for subsequent tests
  popped = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped, nullptr);
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

/**
 * @brief Ensure PopEvent blocks until a producer pushes data
 */
TEST_F(BinlogReaderFixture, PopBlocksUntilEventArrives) {
  std::atomic<bool> pop_completed{false};
  std::thread consumer([&] {
    auto event = ReaderAccess::PopEvent(*reader_);
    pop_completed.store(event != nullptr);
    if (event) {
      EXPECT_EQ(event->primary_key, "7");
    }
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_FALSE(pop_completed.load());

  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "7", 1)));
  consumer.join();
  EXPECT_TRUE(pop_completed.load());
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

/**
 * @brief Confirm PopEvent unblocks and returns nullptr when reader is stopped
 */
TEST_F(BinlogReaderFixture, PopReturnsFalseWhenStopping) {
  std::atomic<bool> pop_result{true};
  std::thread consumer([&] {
    auto event = ReaderAccess::PopEvent(*reader_);
    pop_result.store(event == nullptr);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  ReaderAccess::ShouldStop(*reader_) = true;
  ReaderAccess::QueueCv(*reader_).notify_all();

  consumer.join();
  EXPECT_TRUE(pop_result.load());  // Should be nullptr (true) when stopping
  ReaderAccess::ShouldStop(*reader_) = false;
}

/**
 * @brief Test BinlogReader construction
 */
TEST(BinlogReaderTest, Construction) {
  // Create dependencies
  Connection::Config conn_config;
  conn_config.host = "localhost";
  conn_config.user = "test";
  conn_config.password = "test";

  Connection conn(conn_config);

  index::Index idx(1);
  storage::DocumentStore doc_store;

  config::TableConfig table_config;
  table_config.name = "test_table";
  table_config.primary_key = "id";

  BinlogReader::Config reader_config;
  reader_config.start_gtid = "ffffffff-0000-0000-0000-000000000001:1-1";
  reader_config.queue_size = 1000;
  reader_config.server_id = 12345;  // Test server ID

  config::MysqlConfig mysql_config;  // Use default (UTC timezone)
  BinlogReader reader(conn, idx, doc_store, table_config, mysql_config, reader_config);

  // Should construct successfully
  EXPECT_FALSE(reader.IsRunning());
  EXPECT_EQ(reader.GetProcessedEvents(), 0);
  EXPECT_EQ(reader.GetQueueSize(), 0);
}

/**
 * @brief Test BinlogReader initial state
 */
TEST(BinlogReaderTest, InitialState) {
  Connection::Config conn_config;
  Connection conn(conn_config);

  index::Index idx(1);
  storage::DocumentStore doc_store;

  config::TableConfig table_config;
  table_config.name = "test_table";

  BinlogReader::Config reader_config;
  reader_config.start_gtid = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100";
  reader_config.server_id = 12345;  // Test server ID

  config::MysqlConfig mysql_config;  // Use default (UTC timezone)
  BinlogReader reader(conn, idx, doc_store, table_config, mysql_config, reader_config);

  EXPECT_FALSE(reader.IsRunning());
  EXPECT_EQ(reader.GetCurrentGTID(), "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100");
  EXPECT_EQ(reader.GetQueueSize(), 0);
  EXPECT_EQ(reader.GetProcessedEvents(), 0);
}

/**
 * @brief Test BinlogReader config
 */
TEST(BinlogReaderTest, Config) {
  BinlogReader::Config config;

  // Default values
  EXPECT_EQ(config.queue_size, 10000);
  EXPECT_EQ(config.reconnect_delay_ms, 1000);
  EXPECT_EQ(config.server_id, 0);  // Default server_id is 0 (invalid for replication)

  // Custom values
  config.start_gtid = "test:123";
  config.queue_size = 5000;
  config.reconnect_delay_ms = 500;
  config.server_id = 12345;

  EXPECT_EQ(config.start_gtid, "test:123");
  EXPECT_EQ(config.queue_size, 5000);
  EXPECT_EQ(config.reconnect_delay_ms, 500);
  EXPECT_EQ(config.server_id, 12345);
}

/**
 * @brief Test clean shutdown sequence without threads running
 *
 * Verifies that Stop() can be called safely even when threads are not running,
 * and that internal connection cleanup happens in the correct order.
 */
TEST_F(BinlogReaderFixture, CleanShutdownWithoutThreads) {
  // Stop should be safe even when not running
  EXPECT_FALSE(reader_->IsRunning());
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());

  // Multiple stops should be safe
  reader_->Stop();
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Test shutdown sequence with active queue operations
 *
 * This test simulates threads blocked on queue operations and verifies
 * that Stop() properly unblocks them and allows clean shutdown.
 */
TEST_F(BinlogReaderFixture, ShutdownUnblocksQueueOperations) {
  std::atomic<bool> pop_finished{false};
  std::atomic<bool> push_finished{false};

  // Start thread blocked on Pop (queue is empty)
  std::thread pop_thread([&] {
    auto event = ReaderAccess::PopEvent(*reader_);  // Should block since queue is empty
    pop_finished.store(event != nullptr);
  });

  // Give pop thread time to block on empty queue
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(pop_finished.load());

  // Fill queue to capacity
  ReaderAccess::Config(*reader_).queue_size = 1;
  ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1)));

  // Wait for pop thread to consume the item
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Start thread blocked on Push (queue should fill up again)
  std::thread push_thread([&] {
    ReaderAccess::PushEvent(*reader_, std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1)));
    push_finished.store(true);
  });

  // Give push thread time to complete (queue has space)
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Stop should unblock any remaining operations
  reader_->Stop();

  pop_thread.join();
  push_thread.join();

  EXPECT_TRUE(pop_finished.load());
  EXPECT_TRUE(push_finished.load());

  // Reset state for cleanup
  ReaderAccess::ShouldStop(*reader_) = false;
}

/**
 * @brief Test that binlog_connection_ is properly cleaned up
 *
 * Verifies the critical shutdown sequence fix: threads must complete
 * (including mysql_binlog_close) before mysql_close is called.
 */
TEST_F(BinlogReaderFixture, BinlogConnectionCleanupOrder) {
  // Create a mock scenario where binlog_connection_ exists and reader is running
  Connection::Config binlog_config = connection_config_;
  ReaderAccess::BinlogConnection(*reader_) = std::make_unique<Connection>(binlog_config);
  ReaderAccess::Running(*reader_) = true;  // Simulate running state

  // Verify connection exists
  EXPECT_NE(ReaderAccess::BinlogConnection(*reader_), nullptr);

  // Call Stop - this should properly clean up the connection
  // without double-free or use-after-free errors
  reader_->Stop();

  // Connection should be destroyed
  EXPECT_EQ(ReaderAccess::BinlogConnection(*reader_), nullptr);
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Test rapid start/stop cycles
 *
 * Verifies that the reader can handle rapid start/stop sequences
 * without deadlocks or memory corruption.
 */
TEST_F(BinlogReaderFixture, RapidStartStopCycles) {
  // Rapid stop calls (without start)
  for (int i = 0; i < 5; i++) {
    reader_->Stop();
    EXPECT_FALSE(reader_->IsRunning());
  }

  // Should still be in a valid state
  EXPECT_FALSE(reader_->IsRunning());
  EXPECT_EQ(reader_->GetQueueSize(), 0);
}

/**
 * @brief Test destructor cleanup
 *
 * Verifies that BinlogReader destructor properly calls Stop()
 * and cleans up all resources.
 */
TEST(BinlogReaderTest, DestructorCallsStop) {
  Connection::Config conn_config;
  Connection conn(conn_config);

  index::Index idx(1);
  storage::DocumentStore doc_store;

  config::TableConfig table_config;
  table_config.name = "test_table";

  BinlogReader::Config reader_config;
  reader_config.start_gtid = "ffffffff-0000-0000-0000-000000000001:1-1";
  reader_config.server_id = 12345;  // Test server ID

  // Create reader in a scope
  {
    config::MysqlConfig mysql_config;  // Use default (UTC timezone)
    BinlogReader reader(conn, idx, doc_store, table_config, mysql_config, reader_config);
    EXPECT_FALSE(reader.IsRunning());

    // Simulate having a binlog connection
    Connection::Config binlog_config = conn_config;
    ReaderAccess::BinlogConnection(reader) = std::make_unique<Connection>(binlog_config);

    // Destructor will be called here and should clean up properly
  }

  // If we reach here without crash/hang, the test passes
  SUCCEED();
}

// ===========================================================================
// Tests moved from binlog_reader_bug_fixes_test.cpp
// ===========================================================================

/**
 * @brief An uninterrupted reconnect wait tells the reader loop to keep going
 *
 * The reader loop only leaves its reconnection cycle when a stop was requested.
 * A backoff that simply elapses reports that the loop should continue, so an
 * idle connection cannot end replication.
 */
TEST_F(BinlogReaderFixture, ReaderThreadContinuesOnNormalIdle) {
  ReaderAccess::Config(*reader_).reconnect_delay_ms = 20;
  ASSERT_FALSE(ReaderAccess::ShouldStop(*reader_).load());

  const auto started = std::chrono::steady_clock::now();
  const bool keep_going = ReaderAccess::WaitForReconnectBackoff(*reader_, 1);
  const auto elapsed = std::chrono::steady_clock::now() - started;

  EXPECT_TRUE(keep_going) << "an elapsed backoff must not end the reader loop";
  EXPECT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count(), 20)
      << "the backoff returned before the configured delay";

  // A stop request answers the same call with "leave the loop".
  ReaderAccess::ShouldStop(*reader_) = true;
  EXPECT_FALSE(ReaderAccess::WaitForReconnectBackoff(*reader_, 1)) << "a requested stop must end the reader loop";
  ReaderAccess::ShouldStop(*reader_) = false;
}

/**
 * @brief GTID is not updated when ProcessEvent fails
 *
 * When ProcessEvent() returns false, the GTID should NOT be updated.
 * This prevents data loss on reconnect.
 */
TEST_F(BinlogReaderFixture, GtidNotUpdatedOnProcessEventFailure) {
  reader_config_.queue_size = 100;
  ResetReader();

  // Set initial GTID
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-100");
  EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-100");

  // Create an event with GTID "ffffffff-0000-0000-0000-000000000001:101"
  auto event = MakeEvent(BinlogEventType::INSERT, "101", 1, "test text");
  event.gtid = "ffffffff-0000-0000-0000-000000000001:101";

  // Call ProcessEvent
  bool result = ReaderAccess::ProcessEvent(*reader_, event);

  // If ProcessEvent failed, GTID should remain at original value
  if (!result) {
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-100")
        << "GTID was updated despite ProcessEvent failure";
  }
}

/**
 * @brief Worker thread only updates GTID on successful event processing
 *
 * Simulates the worker thread behavior and verifies that GTID is only
 * updated on successful event processing.
 */
TEST_F(BinlogReaderFixture, WorkerThreadGtidUpdateOnlyOnSuccess) {
  reader_config_.queue_size = 100;
  ResetReader();

  // Set initial state
  reader_->SetCurrentGTID("ffffffff-0000-0000-0000-000000000001:1-50");
  uint64_t initial_processed = reader_->GetProcessedEvents();

  // Create and push a test event
  auto event = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "51", 0, "text"));
  event->gtid = "ffffffff-0000-0000-0000-000000000001:51";

  // Push event to queue
  ReaderAccess::PushEvent(*reader_, std::move(event));
  EXPECT_EQ(reader_->GetQueueSize(), 1);

  // Pop and process manually (simulating worker thread)
  auto popped_event = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped_event, nullptr);

  // Process the event. DML success is not enough to advance GTID; the worker
  // waits for the transaction commit marker.
  bool success = ReaderAccess::ProcessQueuedEvent(*reader_, *popped_event);

  if (success) {
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50");
    EXPECT_EQ(reader_->GetProcessedEvents(), initial_processed + 1);

    BinlogEvent commit_event;
    commit_event.type = BinlogEventType::COMMIT;
    commit_event.gtid = popped_event->gtid;
    EXPECT_TRUE(ReaderAccess::ProcessQueuedEvent(*reader_, commit_event));
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-51");
  } else {
    // Should NOT update GTID
    EXPECT_EQ(reader_->GetCurrentGTID(), "ffffffff-0000-0000-0000-000000000001:1-50")
        << "GTID should not be updated on ProcessEvent failure";
    EXPECT_EQ(reader_->GetProcessedEvents(), initial_processed)
        << "processed_events should not be incremented on failure";
  }
}

/**
 * @brief Pending events are processed during shutdown
 *
 * When Stop() is called, the worker thread processes all remaining events
 * in the queue before exiting.
 */
TEST_F(BinlogReaderFixture, PendingEventsProcessedDuringShutdown) {
  reader_config_.queue_size = 100;
  ResetReader();

  auto event1 = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "1", 1, "text1"));
  auto event2 = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "2", 1, "text2"));
  auto event3 = std::make_unique<BinlogEvent>(MakeEvent(BinlogEventType::INSERT, "3", 1, "text3"));

  ReaderAccess::PushEvent(*reader_, std::move(event1));
  ReaderAccess::PushEvent(*reader_, std::move(event2));
  ReaderAccess::PushEvent(*reader_, std::move(event3));
  EXPECT_EQ(reader_->GetQueueSize(), 3);

  ReaderAccess::ShouldStop(*reader_) = true;

  // PopEvent should still return events when queue is not empty during shutdown
  auto popped1 = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped1, nullptr);
  EXPECT_EQ(popped1->primary_key, "1");

  auto popped2 = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped2, nullptr);
  EXPECT_EQ(popped2->primary_key, "2");

  auto popped3 = ReaderAccess::PopEvent(*reader_);
  ASSERT_NE(popped3, nullptr);
  EXPECT_EQ(popped3->primary_key, "3");

  // Now queue is empty and should_stop is true: PopEvent returns nullptr
  auto popped4 = ReaderAccess::PopEvent(*reader_);
  EXPECT_EQ(popped4, nullptr);
}

/**
 * @brief Multiple Stop() calls are handled safely without use-after-free
 */
TEST_F(BinlogReaderFixture, MultipleStopCallsSafe) {
  reader_->Stop();
  reader_->Stop();
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

/**
 * @brief Concurrent Stop() calls from multiple threads are safe
 */
TEST_F(BinlogReaderFixture, ConcurrentStopCallsSafe) {
  std::vector<std::thread> threads;
  const int num_threads = 10;
  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([this]() { reader_->Stop(); });
  }
  for (auto& t : threads) {
    t.join();
  }
  EXPECT_FALSE(reader_->IsRunning());
}

#endif  // USE_MYSQL
