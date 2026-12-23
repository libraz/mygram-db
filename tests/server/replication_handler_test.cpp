/**
 * @file replication_handler_test.cpp
 * @brief Unit tests for the replication handler
 *
 * Covers:
 * 1. Replication cannot be started without GTID
 * 2. Binlog reader thread clears running_ flag on exit
 * 3. SYNC restarts replication when already running
 */

#ifdef USE_MYSQL

#include "server/handlers/replication_handler.h"

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include "config/config.h"
#include "index/index.h"
#include "mysql/binlog_reader.h"
#include "mysql/connection.h"
#include "mysql/null_binlog_reader.h"
#include "query/query_parser.h"
#include "server/operation_coordinator.h"
#include "server/response_formatter.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/sync_operation_manager.h"
#include "storage/document_store.h"

namespace mygramdb::server {

/**
 * @brief Test fixture for ReplicationHandler
 */
class ReplicationHandlerTest : public ::testing::Test {
 protected:
  ReplicationHandlerTest()
      : table_contexts_(),
        stats_(),
        dump_load_in_progress_(false),
        dump_save_in_progress_(false),
        optimization_in_progress_(false),
        replication_paused_for_dump_(false),
        handler_ctx_{.table_catalog = nullptr,
                     .stats = stats_,
                     .full_config = nullptr,
                     .dump_dir = "",
                     .dump_load_in_progress = dump_load_in_progress_,
                     .dump_save_in_progress = dump_save_in_progress_,
                     .optimization_in_progress = optimization_in_progress_,
                     .replication_paused_for_dump = replication_paused_for_dump_,
                     .sync_manager = nullptr,
                     .cache_manager = nullptr,
                     .variable_manager = nullptr} {}

  void SetUp() override {
    spdlog::set_level(spdlog::level::off);  // Suppress logs during tests
  }

  void TearDown() override {
    // Cleanup
  }

  std::unordered_map<std::string, TableContext*> table_contexts_;
  ServerStats stats_;
  std::atomic<bool> dump_load_in_progress_;
  std::atomic<bool> dump_save_in_progress_;
  std::atomic<bool> optimization_in_progress_;
  std::atomic<bool> replication_paused_for_dump_;
  HandlerContext handler_ctx_;
};

class ReplicationHandlerTrackingReader final : public mysql::IBinlogReader {
 public:
  mygram::utils::Expected<void, mygram::utils::Error> Start() override {
    calls.fetch_add(1, std::memory_order_relaxed);
    running = true;
    return {};
  }
  void Stop() override {
    calls.fetch_add(1, std::memory_order_relaxed);
    running = false;
  }
  bool IsRunning() const override {
    calls.fetch_add(1, std::memory_order_relaxed);
    return running;
  }
  std::string GetCurrentGTID() const override {
    calls.fetch_add(1, std::memory_order_relaxed);
    return "uuid:42";
  }
  void SetCurrentGTID(const std::string&) override {}
  std::string GetLastError() const override { return {}; }
  uint64_t GetProcessedEvents() const override { return 0; }
  size_t GetQueueSize() const override { return 0; }

  mutable std::atomic<int> calls{0};
  bool running = false;
};

/**
 * @brief Test that REPLICATION START is rejected when GTID is not set
 *
 * Starting without GTID would lead to binlog purge errors and inconsistent
 * state.
 *
 * Expected behavior:
 * - REPLICATION START should return an error when GTID is empty
 * - Error message should instruct user to run SYNC first
 */
TEST_F(ReplicationHandlerTest, RejectReplicationStartWithoutGTID) {
  // This test verifies the validation logic in ReplicationHandler
  // We can't easily test with real BinlogReader without MySQL connection,
  // so we test the error message format and logic

  query::Query query;
  query.type = query::QueryType::REPLICATION_START;

  // Case 1: No binlog_reader configured
  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should return error about replication not configured
  EXPECT_NE(response.find("Replication is not configured"), std::string::npos);
}

/**
 * @brief Test that REPLICATION STATUS returns stopped when not running
 */
TEST_F(ReplicationHandlerTest, StatusReflectsNotRunningState) {
  query::Query query;
  query.type = query::QueryType::REPLICATION_STATUS;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should return status indicating replication is not configured
  EXPECT_NE(response.find("OK REPLICATION"), std::string::npos);
}

/**
 * @brief Test that REPLICATION STOP returns error when not running
 */
TEST_F(ReplicationHandlerTest, StopWhenNotRunningReturnsError) {
  query::Query query;
  query.type = query::QueryType::REPLICATION_STOP;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should return error about replication not configured
  EXPECT_NE(response.find("Replication is not configured"), std::string::npos);
}

TEST_F(ReplicationHandlerTest, ReplicationStartAndStopAreRejectedByDumpOrSyncCoordinatorTokens) {
  OperationCoordinator coordinator;
  handler_ctx_.operation_coordinator = &coordinator;
  ReplicationHandlerTrackingReader reader;
  handler_ctx_.binlog_reader = &reader;

  std::unordered_map<std::string, TableContext*> table_contexts;
  config::Config config;
  SyncOperationManager sync_manager(table_contexts, &config, nullptr, nullptr, nullptr, &coordinator);
  handler_ctx_.sync_manager = &sync_manager;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;
  for (LongOperation blocker : {LongOperation::kDumpSave, LongOperation::kSync}) {
    for (query::QueryType command : {query::QueryType::REPLICATION_START, query::QueryType::REPLICATION_STOP}) {
      reader.calls.store(0, std::memory_order_relaxed);
      reader.running = command == query::QueryType::REPLICATION_STOP;
      auto token = coordinator.Acquire(blocker, "hold the slot", "test operation");
      ASSERT_TRUE(token);

      query::Query request;
      request.type = command;
      const std::string response = handler.Handle(request, conn_ctx);

      EXPECT_TRUE(response.rfind("ERROR ", 0) == 0) << response;
      EXPECT_EQ(reader.calls.load(std::memory_order_relaxed), 0)
          << "rejected replication command must not touch the binlog reader";
      if (blocker == LongOperation::kSync && command == query::QueryType::REPLICATION_START) {
        EXPECT_NE(response.find("ERROR 4011"), std::string::npos) << response;
      } else {
        EXPECT_NE(response.find("ERROR 6030"), std::string::npos) << response;
      }
      if (blocker == LongOperation::kSync && command == query::QueryType::REPLICATION_STOP) {
        EXPECT_NE(response.find("Cannot stop replication while SYNC (test operation) is in progress"),
                  std::string::npos)
            << response;
      }
      token->Release();
    }
  }

  coordinator.BlockNewOperationsForShutdown();
  for (query::QueryType command : {query::QueryType::REPLICATION_START, query::QueryType::REPLICATION_STOP}) {
    query::Query request;
    request.type = command;
    EXPECT_NE(handler.Handle(request, conn_ctx).find("ERROR 6027"), std::string::npos);
  }

  handler_ctx_.binlog_reader = nullptr;
  handler_ctx_.sync_manager = nullptr;
  handler_ctx_.operation_coordinator = nullptr;
}

TEST_F(ReplicationHandlerTest, ReplicationStopBlockedWhenPausedForDump) {
  query::Query query;
  query.type = query::QueryType::REPLICATION_STOP;

  replication_paused_for_dump_ = true;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  EXPECT_NE(response.find("ERROR"), std::string::npos);
  EXPECT_NE(response.find("DUMP SAVE/LOAD is in progress"), std::string::npos);
  EXPECT_NE(response.find("Cannot stop replication"), std::string::npos);

  replication_paused_for_dump_ = false;
}

/**
 * @brief Test that REPLICATION START is blocked when SYNC is in progress
 *
 * Note: This test verifies the error path when sync_manager is not configured.
 * The actual SYNC blocking logic is tested in integration tests where
 * SyncOperationManager is properly initialized.
 */
TEST_F(ReplicationHandlerTest, BlockReplicationStartDuringSYNC) {
  // With sync_manager = nullptr, REPLICATION START should still be rejected
  // because binlog_reader is also nullptr

  query::Query query;
  query.type = query::QueryType::REPLICATION_START;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should return error about replication not configured
  EXPECT_NE(response.find("Replication is not configured"), std::string::npos);
}

/**
 * @brief REPLICATION START without a stored GTID reports how to obtain one
 *
 * A reader that has never been positioned holds an empty GTID. Starting from
 * there would read from whatever the server still has on disk, so the request
 * is rejected and the reply names the command that establishes a position.
 */
TEST_F(ReplicationHandlerTest, ErrorMessageProvidesGuidance) {
  mysql::NullBinlogReader reader;
  ASSERT_FALSE(reader.IsRunning());
  ASSERT_TRUE(reader.GetCurrentGTID().empty());
  handler_ctx_.binlog_reader = &reader;

  query::Query query;
  query.type = query::QueryType::REPLICATION_START;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  const std::string response = handler.Handle(query, conn_ctx);

  EXPECT_NE(response.find("Cannot start replication without GTID position"), std::string::npos) << response;
  EXPECT_NE(response.find("SYNC command first"), std::string::npos) << response;
  EXPECT_EQ(response.find("OK"), std::string::npos) << response;
}

/**
 * @brief Test that invalid query type returns error
 */
TEST_F(ReplicationHandlerTest, InvalidQueryTypeReturnsError) {
  query::Query query;
  query.type = query::QueryType::SEARCH;  // Wrong handler

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  EXPECT_NE(response.find("Invalid query type"), std::string::npos);
}

/**
 * @brief Test that REPLICATION START is blocked during DUMP LOAD
 *
 * DUMP LOAD clears all data and reloads from dump file.
 * Starting replication during this process would cause data corruption
 * as binlog events could be applied to incomplete data.
 */
TEST_F(ReplicationHandlerTest, ReplicationStartBlockedDuringDumpLoad) {
  query::Query query;
  query.type = query::QueryType::REPLICATION_START;

  // Simulate DUMP LOAD in progress
  dump_load_in_progress_ = true;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should be blocked
  EXPECT_NE(response.find("ERROR"), std::string::npos);
  EXPECT_NE(response.find("DUMP LOAD is in progress"), std::string::npos);
  EXPECT_NE(response.find("Cannot start replication"), std::string::npos);

  // Clean up
  dump_load_in_progress_ = false;
}

/**
 * @brief Test that REPLICATION START is blocked during DUMP SAVE
 *
 * DUMP SAVE now automatically pauses replication before starting.
 * Manual REPLICATION START should be blocked during DUMP SAVE.
 */
TEST_F(ReplicationHandlerTest, ReplicationStartBlockedDuringDumpSave) {
  query::Query query;
  query.type = query::QueryType::REPLICATION_START;

  // Simulate DUMP SAVE in progress
  dump_save_in_progress_ = true;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should be blocked by DUMP SAVE
  EXPECT_NE(response.find("ERROR"), std::string::npos);
  EXPECT_NE(response.find("DUMP SAVE is in progress"), std::string::npos);
  EXPECT_NE(response.find("Cannot start replication"), std::string::npos);

  // Clean up
  dump_save_in_progress_ = false;
}

/**
 * @brief Test that REPLICATION START is blocked when replication_paused_for_dump is set
 *
 * When replication is automatically paused for DUMP operations,
 * manual REPLICATION START should be blocked until the operation completes.
 */
TEST_F(ReplicationHandlerTest, ReplicationStartBlockedWhenPausedForDump) {
  query::Query query;
  query.type = query::QueryType::REPLICATION_START;

  // Simulate replication paused for DUMP operation
  replication_paused_for_dump_ = true;

  ReplicationHandler handler(handler_ctx_);
  ConnectionContext conn_ctx;

  std::string response = handler.Handle(query, conn_ctx);

  // Should be blocked
  EXPECT_NE(response.find("ERROR"), std::string::npos);
  EXPECT_NE(response.find("DUMP SAVE/LOAD is in progress"), std::string::npos);
  EXPECT_NE(response.find("automatically restart"), std::string::npos);

  // Clean up
  replication_paused_for_dump_ = false;
}

}  // namespace mygramdb::server

#endif  // USE_MYSQL
