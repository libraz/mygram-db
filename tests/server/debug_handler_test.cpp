/**
 * @file debug_handler_test.cpp
 * @brief Unit tests for DebugHandler (DEBUG and OPTIMIZE commands)
 */

#include "server/handlers/debug_handler.h"

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <functional>
#include <future>
#include <mutex>
#include <shared_mutex>

#include "index/index.h"
#include "query/query_parser.h"
#include "server/operation_coordinator.h"
#include "server/response_formatter.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"

namespace mygramdb::index {

/// Index grants this name access to its optimization hook.
class OptimizeConcurrencyTest {
 public:
  static void SetPublishHook(Index& index, std::function<void()> hook) {
    index.before_batch_optimization_publish_hook_for_test_ = std::move(hook);
  }
};

}  // namespace mygramdb::index

namespace mygramdb::server {

class DebugHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    spdlog::set_level(spdlog::level::debug);

    // Create test table context
    table_ctx_ = std::make_unique<TableContext>();
    table_ctx_->name = "test_table";
    table_ctx_->config.ngram_size = 2;
    table_ctx_->index = std::make_unique<index::Index>(2);
    table_ctx_->doc_store = std::make_unique<storage::DocumentStore>();

    // Setup table contexts map
    table_contexts_["test_table"] = table_ctx_.get();

    // Create handler context
    config_ = std::make_unique<config::Config>();
    config::TableConfig table_config;
    table_config.name = "test_table";
    table_config.ngram_size = 2;
    config_->tables.push_back(table_config);

    stats_ = std::make_unique<ServerStats>();

    table_catalog_ = std::make_unique<TableCatalog>(table_contexts_);

    handler_ctx_ = std::make_unique<HandlerContext>(HandlerContext{
        .table_catalog = table_catalog_.get(),
        .stats = *stats_,
        .full_config = config_.get(),
        .dump_dir = "/tmp",
        .dump_load_in_progress = dump_load_in_progress_,
        .dump_save_in_progress = dump_save_in_progress_,
        .optimization_in_progress = optimization_in_progress_,
        .replication_paused_for_dump = replication_paused_for_dump_,
#ifdef USE_MYSQL
        .sync_manager = nullptr,
#endif
    });

    // Create handler
    handler_ = std::make_unique<DebugHandler>(*handler_ctx_);

    // Add test data
    AddTestData();
  }

  void TearDown() override {
    // Reset flags
    dump_load_in_progress_ = false;
    dump_save_in_progress_ = false;
    optimization_in_progress_ = false;
  }

  void AddTestData() {
    // Add documents to index and doc_store
    auto doc_id1 = table_ctx_->doc_store->AddDocument("1", {{"content", "hello world"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id1), "hello world");

    auto doc_id2 = table_ctx_->doc_store->AddDocument("2", {{"content", "test document"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id2), "test document");

    auto doc_id3 = table_ctx_->doc_store->AddDocument("3", {{"content", "another test"}});
    table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id3), "another test");
  }

  void AddSecondTable() {
    second_table_ctx_ = std::make_unique<TableContext>();
    second_table_ctx_->name = "second_table";
    second_table_ctx_->config.ngram_size = 2;
    second_table_ctx_->index = std::make_unique<index::Index>(2);
    second_table_ctx_->doc_store = std::make_unique<storage::DocumentStore>();
    const auto doc_id = second_table_ctx_->doc_store->AddDocument("1", {{"content", "second table"}});
    second_table_ctx_->index->AddDocument(static_cast<index::DocId>(*doc_id), "second table");

    table_contexts_["second_table"] = second_table_ctx_.get();
    table_catalog_ = std::make_unique<TableCatalog>(table_contexts_);
    handler_ctx_->table_catalog = table_catalog_.get();
  }

  std::unique_ptr<TableContext> table_ctx_;
  std::unique_ptr<TableContext> second_table_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<TableCatalog> table_catalog_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<ServerStats> stats_;
  std::atomic<bool> dump_load_in_progress_{false};
  std::atomic<bool> dump_save_in_progress_{false};
  std::atomic<bool> optimization_in_progress_{false};
  std::atomic<bool> replication_paused_for_dump_{false};
  std::unique_ptr<HandlerContext> handler_ctx_;
  std::unique_ptr<DebugHandler> handler_;
  ConnectionContext conn_ctx_;
};

// ============================================================================
// DEBUG Tests
// ============================================================================

TEST_F(DebugHandlerTest, DebugOnBasic) {
  query::Query query;
  query.type = query::QueryType::DEBUG_ON;

  EXPECT_FALSE(conn_ctx_.debug_mode);

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_EQ("OK DEBUG_ON", response);
  EXPECT_TRUE(conn_ctx_.debug_mode);
}

TEST_F(DebugHandlerTest, DebugOffBasic) {
  conn_ctx_.debug_mode = true;

  query::Query query;
  query.type = query::QueryType::DEBUG_OFF;

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_EQ("OK DEBUG_OFF", response);
  EXPECT_FALSE(conn_ctx_.debug_mode);
}

// ============================================================================
// OPTIMIZE Blocking Tests
// ============================================================================

TEST_F(DebugHandlerTest, OptimizeBlockedDuringDumpLoad) {
  // Simulate DUMP LOAD in progress
  dump_load_in_progress_ = true;

  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0 || response.find("Cannot optimize while DUMP LOAD is in progress") == 0)
      << "Response: " << response;
  EXPECT_TRUE(response.find("DUMP LOAD") != std::string::npos) << "Response: " << response;

  // Verify optimization_in_progress was not set
  EXPECT_FALSE(optimization_in_progress_);
}

TEST_F(DebugHandlerTest, OptimizeAllowedDuringDumpSave) {
  // Simulate DUMP SAVE in progress (read_only flag set)
  dump_save_in_progress_ = true;

  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  std::string response = handler_->Handle(query, conn_ctx_);

  // OPTIMIZE should be allowed during DUMP SAVE (for auto-save support)
  // Should not contain blocking messages
  EXPECT_TRUE(response.find("Cannot optimize while DUMP SAVE") == std::string::npos) << "Response: " << response;

  // After completion, optimization_in_progress should be reset
  EXPECT_FALSE(optimization_in_progress_);
}

TEST_F(DebugHandlerTest, OptimizeBlockedWhenAlreadyRunning) {
  // Simulate another OPTIMIZE already running
  optimization_in_progress_ = true;

  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0 || response.find("Another OPTIMIZE operation is already in progress") == 0)
      << "Response: " << response;

  // Verify flag remained true
  EXPECT_TRUE(optimization_in_progress_);
}

// A SYNC can take the slot after the handler's own check for one has passed.
TEST_F(DebugHandlerTest, OptimizeRefusalNamesTheOperationHoldingTheSlot) {
  OperationCoordinator coordinator;
  handler_ctx_->operation_coordinator = &coordinator;
  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  {
    const auto sync = coordinator.Acquire(LongOperation::kSync, "start SYNC", "articles");
    ASSERT_TRUE(sync);
    EXPECT_EQ(handler_->Handle(query, conn_ctx_),
              "ERROR 4011 Cannot optimize while SYNC is in progress for tables: articles");
  }
  {
    const auto dump = coordinator.Acquire(LongOperation::kDumpSave, "save dump", "a.dmp");
    ASSERT_TRUE(dump);
    EXPECT_EQ(handler_->Handle(query, conn_ctx_), "ERROR 6030 Cannot optimize while DUMP SAVE (a.dmp) is in progress");
  }
  EXPECT_EQ(handler_->Handle(query, conn_ctx_).rfind("OK OPTIMIZED", 0), 0U);

  coordinator.BlockNewOperationsForShutdown();
  EXPECT_EQ(handler_->Handle(query, conn_ctx_), "ERROR 6027 Cannot optimize for 'test_table': server is shutting down");
}

TEST_F(DebugHandlerTest, OptimizeAllowedWhenNoBlockingOperations) {
  // Ensure all flags are false
  EXPECT_FALSE(dump_load_in_progress_);
  EXPECT_FALSE(dump_save_in_progress_);
  EXPECT_FALSE(optimization_in_progress_);

  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should succeed (might return OK or error depending on optimization result)
  // At minimum, should not contain the blocking messages
  EXPECT_TRUE(response.find("DUMP LOAD") == std::string::npos) << "Response: " << response;
  EXPECT_TRUE(response.find("DUMP SAVE") == std::string::npos) << "Response: " << response;

  // After completion, optimization_in_progress should be reset
  EXPECT_FALSE(optimization_in_progress_);
}

TEST_F(DebugHandlerTest, OptimizeWithoutTableOptimizesEveryCatalogTable) {
  AddSecondTable();

  query::Query query;
  query.type = query::QueryType::OPTIMIZE;

  const std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_EQ(response.rfind("OK OPTIMIZED tables=2", 0), 0U) << "Response: " << response;
  EXPECT_FALSE(optimization_in_progress_);
}

TEST_F(DebugHandlerTest, OptimizeFlagResetAfterCompletion) {
  // Verify optimization_in_progress is reset even if optimization completes
  EXPECT_FALSE(optimization_in_progress_);

  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  std::string response = handler_->Handle(query, conn_ctx_);

  // After handle completes, flag should be reset
  EXPECT_FALSE(optimization_in_progress_) << "optimization_in_progress should be reset after completion";
}

TEST_F(DebugHandlerTest, OptimizeInvalidTable) {
  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "nonexistent_table";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  // optimization_in_progress should still be reset even on error
  EXPECT_FALSE(optimization_in_progress_);
}

// Binlog apply takes the table's generation lock exclusively. It must get it while OPTIMIZE runs, and
// what it writes, or a load that replaces the index contents, must survive the optimize.
TEST_F(DebugHandlerTest, BinlogApplyProceedsWhileOptimizeRuns) {
  bool applied = false;
  index::OptimizeConcurrencyTest::SetPublishHook(*table_ctx_->index, [&] {
    if (applied) {
      return;
    }
    applied = std::async(std::launch::async, [&] {
                const std::unique_lock<std::shared_mutex> lock(*table_ctx_->generation_mutex, std::try_to_lock);
                if (!lock.owns_lock()) {
                  return false;
                }
                table_ctx_->index->AddDocument(100, "hello again");
                table_ctx_->index->RemoveDocument(2, "test document");
                return true;
              }).get();
  });
  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  const std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_EQ(response.rfind("OK OPTIMIZED tables=1", 0), 0U) << response;
  EXPECT_TRUE(applied) << "OPTIMIZE held the generation lock";
  EXPECT_EQ(table_ctx_->index->SearchAnd({"he", "el"}), (std::vector<index::DocId>{1, 100}));
  EXPECT_EQ(table_ctx_->index->SearchAnd({"te", "es"}), (std::vector<index::DocId>{3}));
}

TEST_F(DebugHandlerTest, OptimizeDiscardsItsWorkWhenALoadReplacesTheIndexContents) {
  const index::Index* const original = table_ctx_->index.get();
  bool replaced = false;
  index::OptimizeConcurrencyTest::SetPublishHook(*table_ctx_->index, [&] {
    if (replaced) {
      return;
    }
    index::Index loaded(2);
    loaded.AddDocument(7, "hello");
    table_ctx_->index->ReplaceWithLoaded(loaded);
    replaced = true;
  });
  query::Query query;
  query.type = query::QueryType::OPTIMIZE;
  query.table = "test_table";

  handler_->Handle(query, conn_ctx_);

  ASSERT_TRUE(replaced);
  EXPECT_EQ(table_ctx_->index.get(), original);
  EXPECT_EQ(table_ctx_->index->SearchAnd({"he", "el"}), (std::vector<index::DocId>{7}));
  EXPECT_TRUE(table_ctx_->index->SearchAnd({"te", "es"}).empty());
}

}  // namespace mygramdb::server
